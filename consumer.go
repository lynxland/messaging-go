package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
)

type consumerState int8

const (
	consumerIdle    consumerState = iota // 尚未 Start
	consumerRunning                      // Start 之后、全部订阅退出之前
	consumerClosed                       // 已停止，不可再 Start
)

// subscription 是一条已注册的订阅：引擎参数 + 包装好的处理函数。
type subscription struct {
	sub     Subscription
	handler HandlerFunc
}

// Consumer 是消费端容器。
//
// 它管理一组订阅的生命周期，并把确认协议与错误处理统一实现在引擎之外，
// 使各引擎只需关心"拉取 / 确认"两件事。
//
//	consumer, _ := messaging.NewConsumer(receiver, messaging.WithConsumeMiddleware(messaging.Recover()))
//	_ = messaging.SubscribeTyped[OrderCreated](consumer, "order.events", handle, messaging.WithGroup("billing"))
//	go func() { _ = consumer.Start(ctx) }()
//	// ...
//	_ = consumer.Stop(shutdownCtx)
//
// Start(ctx) error 与 Stop(ctx) error 的签名与 Kratos 的 transport.Server 一致，
// 可直接注册为 Kratos Server。Start 会阻塞直到 Stop 被调用、ctx 被取消，
// 或某个订阅遇到无法恢复的错误；返回时关闭 Receiver。
type Consumer struct {
	receiver     Receiver
	logger       *slog.Logger
	marshaler    Marshaler
	middlewares  []ConsumeMiddleware
	errorHandler ErrorHandler
	subs         []*subscription

	mu       sync.Mutex
	state    consumerState
	stopped  bool
	cancel   context.CancelFunc
	stopCh   chan struct{}
	finished chan struct{}
}

// NewConsumer 基于引擎的 Receiver 创建消费端。
func NewConsumer(receiver Receiver, opts ...Option) (*Consumer, error) {
	if receiver == nil {
		return nil, ErrNilReceiver
	}
	s := newSettings(opts)
	return &Consumer{
		receiver:     receiver,
		logger:       s.logger,
		marshaler:    s.marshaler,
		middlewares:  s.consumeMws,
		errorHandler: s.errorHandler,
	}, nil
}

// Marshaler 返回 Consumer 使用的 Marshaler（由 WithMarshaler 设置，默认 JSON）。
func (c *Consumer) Marshaler() Marshaler { return c.marshaler }

// Subscribe 注册一条订阅。必须在 Start 之前调用。
//
// 处理链自外向内依次为：确认协议（Ack / ErrorHandler）→ Consumer 级中间件 →
// 订阅级中间件 → handler。因此中间件内部的失败（例如 Retry 耗尽）最终都会交给 ErrorHandler。
func (c *Consumer) Subscribe(destination string, handler HandlerFunc, opts ...SubscribeOption) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != consumerIdle {
		if c.state == consumerClosed {
			return ErrConsumerClosed
		}
		return ErrConsumerRunning
	}
	if destination == "" {
		return ErrEmptyDestination
	}
	if handler == nil {
		return ErrNilHandler
	}

	var sub Subscription
	for _, opt := range opts {
		if opt != nil {
			opt(&sub)
		}
	}
	sub.Destination = destination
	if sub.Concurrency < 1 {
		sub.Concurrency = 1
	}

	h := chainConsume(handler, sub.middlewares)
	h = chainConsume(h, c.middlewares)
	h = c.withAckProtocol(h, sub.AckMode)

	c.subs = append(c.subs, &subscription{sub: sub, handler: h})
	return nil
}

// Start 启动全部订阅并阻塞，直到 Stop 被调用、ctx 被取消，或某个订阅遇到无法恢复的错误。
//
// 正常停止返回 nil；返回非 nil 表示有订阅因错误而停止。多条订阅都失败时，返回的错误包含
// 每一条的原因（errors.Join），用 errors.Is 逐个判断。Start 返回时会关闭 Receiver，
// 因此 Consumer 不能重复启动。
func (c *Consumer) Start(ctx context.Context) (retErr error) {
	c.mu.Lock()
	switch c.state {
	case consumerRunning:
		c.mu.Unlock()
		return ErrAlreadyStarted
	case consumerClosed:
		c.mu.Unlock()
		return ErrConsumerClosed
	}
	if len(c.subs) == 0 {
		c.mu.Unlock()
		return ErrNoSubscriptions
	}
	c.state = consumerRunning
	c.stopped = false
	c.stopCh = make(chan struct{})
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	done := make(chan struct{})     // 全部 Receive 已返回
	finished := make(chan struct{}) // Start 即将返回、Receiver 已关闭
	c.finished = finished
	subs := c.subs
	c.mu.Unlock()

	defer func() {
		defer close(finished)
		c.mu.Lock()
		c.state = consumerClosed
		c.mu.Unlock()
		if err := c.receiver.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("messaging: close receiver: %w", err))
		}
	}()

	errCh := make(chan error, len(subs))
	var wg sync.WaitGroup
	for _, s := range subs {
		wg.Add(1)
		go func(s *subscription) {
			defer wg.Done()
			errCh <- c.receiver.Receive(runCtx, s.sub, s.handler)
		}(s)
	}
	go func() {
		wg.Wait()
		close(done)
	}()

	retErr = c.wait(ctx, errCh)
	cancel()
	<-done
	// 全部订阅都已返回（<-done），errCh 里每条订阅恰好一个结果。把所有非 nil 错误都聚合进返回值：
	// 多条订阅因不同原因失败时只报第一个，会让排障走错方向。errors.Join 对全 nil 返回 nil，
	// 所以正常停止仍然是 nil；调用方用 errors.Is 可以逐个判断。
	errs := []error{retErr}
	for len(errCh) > 0 {
		if err := <-errCh; err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Stop 请求停止全部订阅，并等待在途消息处理完成。
//
// 已经开始处理的消息会被处理完（不中断），尚未开始的不会再被投递；等待超过 ctx 的
// 截止时间则返回错误。Stop 返回时 Receiver 已被关闭、Consumer 已不可再 Start。
// Stop 可重复调用。从未 Start 过的 Consumer 调用 Stop 后不可再 Start，此时 Receiver 不会被关闭。
func (c *Consumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	// cancel 只在 Start 中赋值：为 nil 说明从未 Start 过。此时没有可停止的东西，
	// 直接标记关闭；Receiver 保持打开，留给调用方。重复调用同样走这里。
	cancel, finished := c.cancel, c.finished
	if cancel == nil {
		c.state = consumerClosed
		c.mu.Unlock()
		return nil
	}
	if !c.stopped {
		c.stopped = true
		close(c.stopCh)
	}
	c.mu.Unlock()
	cancel()
	select {
	case <-finished:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("messaging: timed out waiting for the consumer to stop: %w", ctx.Err())
	}
}

// wait 阻塞直到收到停止信号（ctx 取消或 Stop 调用），或某个订阅先退出了 Receive。
func (c *Consumer) wait(ctx context.Context, errCh <-chan error) error {
	select {
	case <-ctx.Done():
		return nil
	case <-c.stopCh:
		return nil
	case err := <-errCh:
		if err == nil && !c.stopping(ctx) {
			return ErrSubscriptionStopped
		}
		return err
	}
}

// stopping 判断是否已收到停止信号。
func (c *Consumer) stopping(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	select {
	case <-c.stopCh:
		return true
	default:
		return false
	}
}

// withAckProtocol 在处理链最外层实现确认协议：
//
//   - 处理成功（且未被 Nack）或 ErrorHandler 返回 nil 时 Ack；否则把错误交给引擎，由引擎停止订阅；
//   - AckManual 下 handler 必须显式 Ack 或 Nack：未 Ack 就返回视为失败；
//   - 任何模式下 Nack 都表示处理失败——否则该消息既不会被提交、也无法被重新投递，
//     分区的提交进度会一直卡在这里。
//
// Receiver 需为每条投递的消息绑定确认句柄（没有确认语义的引擎绑定 NopAcknowledger）。
func (c *Consumer) withAckProtocol(next HandlerFunc, mode AckMode) HandlerFunc {
	eh := c.errorHandler
	if eh == nil {
		eh = c.defaultErrorHandler()
	}
	return func(ctx context.Context, msg *Message) error {
		err := next(ctx, msg)
		if err == nil {
			switch {
			case msg.ackState == ackNacked:
				err = ErrNacked
			case mode == AckManual && msg.ackState == ackPending:
				err = ErrNotAcknowledged
			}
		}
		if err != nil {
			if err = eh(ctx, msg, err); err != nil {
				return err
			}
		}
		// 幂等：已经 Ack 过时为 no-op。
		return msg.Ack(ctx)
	}
}

// defaultErrorHandler 记录失败并原样返回错误，使订阅停止（fail-fast，保证至少一次）。
func (c *Consumer) defaultErrorHandler() ErrorHandler {
	return func(ctx context.Context, msg *Message, err error) error {
		c.logger.ErrorContext(ctx, "message handler failed, stopping subscription",
			slog.String("destination", msg.Destination),
			slog.String("key", msg.Key),
			slog.String("id", msg.Header(HeaderID)),
			slog.Any("error", err),
		)
		return err
	}
}
