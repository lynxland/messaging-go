// Package memory 提供进程内的消息引擎，同时实现 messaging.Sender 与 messaging.Receiver。
//
// 它不依赖任何外部服务，主要用于业务代码的单元测试，以及验证核心层不耦合具体引擎。
//
// 语义：
//   - 同一"目的地 + 消费组"对应一个队列，组内多个消费者竞争消费；
//   - 不同消费组各自收到该目的地的全部消息；
//   - 尚无订阅者时发送的消息会暂存，由该目的地的第一个订阅者接收；
//   - 没有确认语义：handler 返回 nil 即视为成功，返回 error 则 Receive 返回该错误。
package memory

import (
	"context"
	"errors"
	"sync"

	"github.com/lynxland/messaging-go"
)

// ErrClosed 表示 Broker 已关闭。
var ErrClosed = errors.New("messaging/memory: broker is closed")

// Option 配置 Broker。
type Option func(*Broker)

// WithQueueCapacity 设置每个队列的容量，默认 1024。队列满时 Send 会阻塞直到消息被消费
// 或 ctx 取消。
func WithQueueCapacity(n int) Option {
	return func(b *Broker) {
		if n > 0 {
			b.capacity = n
		}
	}
}

// queue 是一个目的地 + 消费组对应的消息队列。
type queue struct {
	ch chan *messaging.Message
}

// Broker 是进程内消息引擎。
type Broker struct {
	mu       sync.Mutex
	capacity int
	closed   bool
	queues   map[string]*queue   // key: 目的地 + "\x00" + 消费组
	byDest   map[string][]*queue // 目的地 → 该目的地下的全部队列
	staging  map[string]*queue   // 目的地 → 尚无订阅者时的暂存队列
	notify   chan struct{}       // 有新订阅者注册时发出信号
}

var (
	_ messaging.Sender   = (*Broker)(nil)
	_ messaging.Receiver = (*Broker)(nil)
)

// NewBroker 创建进程内消息引擎。
func NewBroker(opts ...Option) *Broker {
	b := &Broker{
		capacity: 1024,
		queues:   map[string]*queue{},
		byDest:   map[string][]*queue{},
		staging:  map[string]*queue{},
		notify:   make(chan struct{}, 1),
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// WaitSubscribed 阻塞直到 destination 上已有 n 个消费组完成注册，或 ctx 被取消
// （同一消费组内的竞争消费者共用一个队列，只计一次）。
//
// 消费者通常在 goroutine 中启动，注册是异步的。同一目的地有多个消费组时，
// 应在全部注册完成后再发送消息，否则尚未注册的消费组会收不到消息。
func (b *Broker) WaitSubscribed(ctx context.Context, destination string, n int) error {
	for {
		b.mu.Lock()
		ok := len(b.byDest[destination]) >= n
		b.mu.Unlock()
		if ok {
			return nil
		}
		select {
		case <-b.notify:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Send 把消息投递到目的地的全部队列。每个队列收到的是消息的副本，互不影响。
//
// 目的地尚无订阅者时消息进入暂存队列；队列已满时阻塞。
func (b *Broker) Send(ctx context.Context, destination string, msgs ...*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	queues := b.byDest[destination]
	if len(queues) == 0 {
		q := b.staging[destination]
		if q == nil {
			q = b.newQueueLocked()
			b.staging[destination] = q
		}
		queues = []*queue{q}
	}
	b.mu.Unlock()

	for _, q := range queues {
		for _, m := range msgs {
			select {
			case q.ch <- clone(m, destination):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

// Receive 从"目的地 + 消费组"对应的队列持续消费，直到 ctx 被取消或 handler 返回错误。
//
// Concurrency 大于 1 时启动多个 worker 竞争消费；任一 worker 失败则停止全部 worker 并返回该错误。
func (b *Broker) Receive(ctx context.Context, sub messaging.Subscription, handler messaging.HandlerFunc) error {
	q, err := b.register(sub)
	if err != nil {
		return err
	}
	workers := max(1, sub.Concurrency)

	// 已开始处理的消息不被停止信号打断：handler 使用去掉取消信号的 ctx。
	handlerCtx := context.WithoutCancel(ctx)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-runCtx.Done():
					errCh <- nil
					return
				case m := <-q.ch:
					// 取到消息时刚好收到停止信号：直接丢弃，不开始处理。
					if runCtx.Err() != nil {
						errCh <- nil
						return
					}
					if err := handler(handlerCtx, m); err != nil {
						errCh <- err
						return
					}
				}
			}
		}()
	}

	var firstErr error
	go func() {
		wg.Wait()
		cancel()
	}()
	for i := 0; i < workers; i++ {
		if err := <-errCh; err != nil && firstErr == nil {
			firstErr = err
			cancel()
		}
	}
	return firstErr
}

// Close 关闭 Broker。之后再 Send / Receive 会返回 ErrClosed；已关闭时重复调用返回 nil。
// 正在进行的 Receive 需要通过取消其 ctx 来结束。
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	return nil
}

// newQueueLocked 创建队列，调用方需持有 b.mu。
func (b *Broker) newQueueLocked() *queue {
	return &queue{ch: make(chan *messaging.Message, b.capacity)}
}

// register 返回订阅对应的队列：同一消费组的后续订阅者复用已有队列；
// 目的地的第一个订阅者接管订阅前暂存的消息。
func (b *Broker) register(sub messaging.Subscription) (*queue, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	key := sub.Destination + "\x00" + sub.Group
	if q, ok := b.queues[key]; ok {
		return q, nil
	}
	q := b.staging[sub.Destination]
	if q != nil {
		delete(b.staging, sub.Destination)
	} else {
		q = b.newQueueLocked()
	}
	b.queues[key] = q
	b.byDest[sub.Destination] = append(b.byDest[sub.Destination], q)
	select {
	case b.notify <- struct{}{}:
	default:
	}
	return q, nil
}

// clone 复制出一条入站消息：拷贝 Payload 与 Headers，填上来源，并绑定 no-op 的确认句柄
// （内存引擎没有确认语义，但绑定后手动确认模式的行为与其他引擎一致）。
func clone(m *messaging.Message, destination string) *messaging.Message {
	payload := make([]byte, len(m.Payload))
	copy(payload, m.Payload)
	msg := &messaging.Message{
		Key:         m.Key,
		Payload:     payload,
		Headers:     m.Headers.Clone(),
		Destination: destination,
	}
	msg.SetAcknowledger(messaging.NopAcknowledger())
	return msg
}
