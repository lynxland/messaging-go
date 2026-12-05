package redis

import (
	"context"
	"fmt"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/lynxland/messaging-go"
)

// PubSubProducerConfig 描述 Pub/Sub 生产端单个 channel 的覆写配置。
type PubSubProducerConfig struct {
	// Channel 是真实物理 channel 名；为空时使用逻辑名。
	Channel string
	// Conn 覆盖该 channel 使用的 Redis 实例；为 nil 时复用全局 Conn。
	Conn *ConnConfig
}

// PubSubSenderConfig 配置 Pub/Sub 生产端。Conn 可留空（此时 Channels 非空且每个条目均需指定 Conn）。
type PubSubSenderConfig struct {
	Conn     ConnConfig
	Channels map[string]PubSubProducerConfig
}

// PubSubConsumerConfig 描述 Pub/Sub 与 Shard Pub/Sub 消费端参数。
type PubSubConsumerConfig struct {
	// Channel 是真实物理 channel 名，仅在 PubSubReceiverConfig.Channels 中有效；为空时使用逻辑名。
	Channel string
	// Conn 覆盖该 channel 使用的 Redis 实例，仅在 PubSubReceiverConfig.Channels 中有效；为 nil 时复用全局 Conn。
	Conn *ConnConfig
	// DrainTimeout 是停止时等待在途 handler 的最长时间，默认 30s。
	DrainTimeout time.Duration
}

// PubSubReceiverConfig 配置 Pub/Sub 消费端。Conn 与 Default 均可留空。
type PubSubReceiverConfig struct {
	Conn     ConnConfig
	Default  PubSubConsumerConfig
	Channels map[string]PubSubConsumerConfig
}

type pubSubSenderRoute struct {
	client          goredis.UniversalClient
	physicalChannel string
}

// PubSubSender 使用 PUBLISH 向 channel 发送消息，支持按逻辑名映射到不同物理 channel 与实例。
type PubSubSender struct {
	pool          *clientPool
	defaultClient goredis.UniversalClient
	routes        map[string]pubSubSenderRoute
}

var _ messaging.Sender = (*PubSubSender)(nil)

// NewPubSubSender 创建 Pub/Sub 模式的生产端。
func NewPubSubSender(cfg PubSubSenderConfig) (*PubSubSender, error) {
	hasDefault := hasConn(cfg.Conn)
	if !hasDefault && len(cfg.Channels) == 0 {
		return nil, ErrNoAddrs
	}
	pool := newClientPool()
	var defaultConn resolvedConn
	var defaultClient goredis.UniversalClient
	var err error
	if hasDefault {
		defaultConn, err = resolveConn(cfg.Conn)
		if err != nil {
			return nil, err
		}
		defaultClient = pool.acquire(defaultConn)
	}

	var routes map[string]pubSubSenderRoute
	if len(cfg.Channels) > 0 {
		routes = make(map[string]pubSubSenderRoute, len(cfg.Channels))
		for logical, ov := range cfg.Channels {
			if logical == "" {
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: logical channel name must not be empty")
			}
			var chConn resolvedConn
			switch {
			case ov.Conn != nil:
				chConn, err = resolveConn(*ov.Conn)
				if err != nil {
					_ = pool.Close()
					return nil, fmt.Errorf("messaging/redis: channel %q: %w", logical, err)
				}
			case hasDefault:
				chConn = defaultConn
			default:
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: channel %q: %w", logical, ErrNoAddrs)
			}
			physical := logical
			if ov.Channel != "" {
				physical = ov.Channel
			}
			routes[logical] = pubSubSenderRoute{
				client:          pool.acquire(chConn),
				physicalChannel: physical,
			}
		}
	}

	return &PubSubSender{
		pool:          pool,
		defaultClient: defaultClient,
		routes:        routes,
	}, nil
}

// Send 把每条消息编码后 PUBLISH 到 destination 对应的物理 channel。返回 nil 只表示 Redis 已把消息
// 分发出去，不代表有订阅者收到：没有订阅者时消息直接丢弃。
func (s *PubSubSender) Send(ctx context.Context, destination string, msgs ...*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	client, physical := s.defaultClient, destination
	if route, ok := s.routes[destination]; ok {
		client, physical = route.client, route.physicalChannel
	} else if client == nil {
		return fmt.Errorf("%w: %q", ErrUnknownDestination, destination)
	}
	return publish(ctx, client, func(*messaging.Message) (string, error) { return physical, nil }, msgs)
}

// Close 关闭全部自建的底层客户端。重复调用幂等。
func (s *PubSubSender) Close() error {
	return s.pool.Close()
}

type resolvedPubSubConsumer struct {
	client          goredis.UniversalClient
	physicalChannel string
	drainTimeout    time.Duration
}

func resolvePubSubConsumerDefault(c PubSubConsumerConfig) (resolvedPubSubConsumer, error) {
	if c.Channel != "" {
		return resolvedPubSubConsumer{}, fmt.Errorf("messaging/redis: Default.Channel must be empty (set physical channel in Channels)")
	}
	if c.Conn != nil {
		return resolvedPubSubConsumer{}, fmt.Errorf("messaging/redis: Default.Conn must be nil (set default Redis in Conn)")
	}
	if c.DrainTimeout < 0 {
		return resolvedPubSubConsumer{}, fmt.Errorf("messaging/redis: DrainTimeout must be positive, got %s", c.DrainTimeout)
	}
	d := c.DrainTimeout
	if d == 0 {
		d = defaultDrainTimeout
	}
	return resolvedPubSubConsumer{drainTimeout: d}, nil
}

// PubSubReceiver 使用 SUBSCRIBE 接收 channel 上的消息，每个订阅者都会收到全部消息。
type PubSubReceiver struct {
	pool       *clientPool
	hasDefault bool
	def        resolvedPubSubConsumer
	routes     map[string]resolvedPubSubConsumer
}

var _ messaging.Receiver = (*PubSubReceiver)(nil)

// NewPubSubReceiver 创建 Pub/Sub 模式的消费端。
func NewPubSubReceiver(cfg PubSubReceiverConfig) (*PubSubReceiver, error) {
	hasDefault := hasConn(cfg.Conn)
	if !hasDefault && len(cfg.Channels) == 0 {
		return nil, ErrNoAddrs
	}
	base, err := resolvePubSubConsumerDefault(cfg.Default)
	if err != nil {
		return nil, err
	}
	pool := newClientPool()
	var defaultConn resolvedConn
	if hasDefault {
		defaultConn, err = resolveConn(cfg.Conn)
		if err != nil {
			return nil, err
		}
		base.client = pool.acquire(defaultConn)
	}

	var routes map[string]resolvedPubSubConsumer
	if len(cfg.Channels) > 0 {
		routes = make(map[string]resolvedPubSubConsumer, len(cfg.Channels))
		for logical, ov := range cfg.Channels {
			if logical == "" {
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: logical channel name must not be empty")
			}
			var chConn resolvedConn
			switch {
			case ov.Conn != nil:
				chConn, err = resolveConn(*ov.Conn)
				if err != nil {
					_ = pool.Close()
					return nil, fmt.Errorf("messaging/redis: channel %q: %w", logical, err)
				}
			case hasDefault:
				chConn = defaultConn
			default:
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: channel %q: %w", logical, ErrNoAddrs)
			}
			if ov.DrainTimeout < 0 {
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: channel %q: DrainTimeout must be positive, got %s", logical, ov.DrainTimeout)
			}
			drain := base.drainTimeout
			if ov.DrainTimeout > 0 {
				drain = ov.DrainTimeout
			}
			physical := logical
			if ov.Channel != "" {
				physical = ov.Channel
			}
			routes[logical] = resolvedPubSubConsumer{
				client:          pool.acquire(chConn),
				physicalChannel: physical,
				drainTimeout:    drain,
			}
		}
	}

	return &PubSubReceiver{
		pool:       pool,
		hasDefault: hasDefault,
		def:        base,
		routes:     routes,
	}, nil
}

// Receive 实现 messaging.Receiver：订阅 destination 对应的物理 channel 并持续投递消息，直到 ctx 被取消。
//
// Pub/Sub 没有确认语义：消息交给 handler 即结束，handler 失败只会让订阅停止，消息不会被重新投递。
// 连接断开时 go-redis 会自动重连并重新订阅，断线期间的消息会丢失。订阅不能指定消费组。
func (r *PubSubReceiver) Receive(ctx context.Context, sub messaging.Subscription, handler messaging.HandlerFunc) error {
	if err := rejectGroup(sub); err != nil {
		return err
	}
	target := r.def
	physical := sub.Destination
	if route, ok := r.routes[sub.Destination]; ok {
		target = route
		physical = route.physicalChannel
	} else if !r.hasDefault {
		return fmt.Errorf("%w: %q", ErrUnknownDestination, sub.Destination)
	}
	return consumeChannels(ctx, target.client, target.drainTimeout, sub, handler, []string{physical})
}

// Close 关闭全部自建的底层客户端。重复调用幂等。
func (r *PubSubReceiver) Close() error {
	return r.pool.Close()
}

// publish 把消息编码为 Pub/Sub 信封后发布，channelFor 决定每条消息发往哪个 channel。
// 多条消息用一个 pipeline 发送。
func publish(ctx context.Context, client goredis.UniversalClient, channelFor func(*messaging.Message) (string, error), msgs []*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	channels := make([]string, len(msgs))
	payloads := make([][]byte, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return messaging.ErrNilMessage
		}
		channel, err := channelFor(m)
		if err != nil {
			return err
		}
		payload, err := encodePubSub(m)
		if err != nil {
			return err
		}
		channels[i], payloads[i] = channel, payload
	}
	if len(msgs) == 1 {
		if err := client.Publish(ctx, channels[0], payloads[0]).Err(); err != nil {
			return fmt.Errorf("messaging/redis: publish to %s: %w", channels[0], err)
		}
		return nil
	}
	cmds, err := client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for i := range msgs {
			pipe.Publish(ctx, channels[i], payloads[i])
		}
		return nil
	})
	if err == nil {
		for _, cmd := range cmds {
			if cmd.Err() != nil {
				err = cmd.Err()
				break
			}
		}
	}
	if err != nil {
		return fmt.Errorf("messaging/redis: publish %d message(s): %w", len(msgs), err)
	}
	return nil
}

// rejectGroup 拒绝 Pub/Sub 订阅上的消费组。
func rejectGroup(sub messaging.Subscription) error {
	if sub.Group == "" {
		return nil
	}
	return fmt.Errorf("%w: destination %q", ErrGroupNotSupported, sub.Destination)
}

// consumeChannels 为每个 channel 各开一个订阅，全部消息汇入同一个消费循环。
// 在 Cluster 下 go-redis 按 channel 的 hash slot 选择节点，各分片的连接因此可能落在不同节点上。
func consumeChannels(ctx context.Context, client goredis.UniversalClient, drainTimeout time.Duration, sub messaging.Subscription,
	handler messaging.HandlerFunc, channels []string) error {
	return runWorkers(ctx, handler, sub.Concurrency, drainTimeout,
		func(ctx context.Context, dispatch func(*messaging.Message) bool) error {
			var wg sync.WaitGroup
			errs := make(chan error, len(channels))
			for _, channel := range channels {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := subscribeChannel(ctx, client, sub, channel, dispatch); err != nil {
						errs <- err
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					return err
				}
			}
			return nil
		})
}

// subscribeChannel 订阅一个 channel，把收到的消息逐条交给 dispatch。ctx 被取消或被要求停止时返回 nil。
//
// go-redis 的 Client.Subscribe 不等待服务端确认，连接失败也只会被后台重连循环吞掉——订阅看起来
// 成功了，实际上永远收不到消息。所以这里先同步等到 SUBSCRIBE 的确认再进入消息循环：
// 引擎不可达、鉴权失败等问题会在启动时作为 Receive 的错误返回，而不是静默挂住。
func subscribeChannel(ctx context.Context, client goredis.UniversalClient, sub messaging.Subscription,
	channel string, dispatch func(*messaging.Message) bool) error {
	// 订阅连接的生命周期由 Close 控制、不跟随 ctx：停止时先让下面的循环退出，再关闭连接。
	subscription := client.Subscribe(context.WithoutCancel(ctx), channel)
	defer subscription.Close()
	first, err := awaitSubscribed(ctx, subscription, channel)
	if err != nil || ctx.Err() != nil {
		return err
	}
	// Receive 返回的第一条通常是订阅确认，但 go-redis 不保证类型；若已是真实消息则直接投递，不能丢。
	if first != nil && !dispatch(pubsubMessage(sub.Destination, first)) {
		return nil
	}
	msgs := subscription.Channel()
	for {
		// 没有新消息时也要能响应停止，所以不能直接 range。
		var m *goredis.Message
		select {
		case <-ctx.Done():
			return nil
		case next, ok := <-msgs:
			if !ok {
				// 消息通道只在订阅被关闭时结束；不是我们自己关的，就是订阅出了问题。
				return fmt.Errorf("messaging/redis: subscription to channel %q was closed", channel)
			}
			m = next
		}
		if !dispatch(pubsubMessage(sub.Destination, m)) {
			return nil
		}
	}
}

// awaitSubscribed 等待服务端对 SUBSCRIBE 的确认，返回确认之前先到达的真实消息（没有则为 nil）。
// 阻塞读不响应 ctx 取消，所以放在单独的 goroutine 里，ctx 先结束时关闭订阅让读返回；
// 此时返回 nil, nil，由调用方通过 ctx.Err() 判断正在停止。
func awaitSubscribed(ctx context.Context, subscription *goredis.PubSub, channel string) (*goredis.Message, error) {
	type result struct {
		msg interface{}
		err error
	}
	// 握手的读 goroutine；Close 之后它会收到 ErrClosed 退出。
	handshake := make(chan result, 1)
	go func() {
		msg, err := subscription.Receive(context.WithoutCancel(ctx))
		handshake <- result{msg, err}
	}()
	select {
	case r := <-handshake:
		if r.err != nil {
			return nil, fmt.Errorf("messaging/redis: subscribe to channel %q: %w", channel, r.err)
		}
		if m, ok := r.msg.(*goredis.Message); ok {
			return m, nil
		}
		return nil, nil
	case <-ctx.Done():
		// 关闭订阅会打断握手 goroutine 里正在阻塞的读。
		_ = subscription.Close()
		<-handshake
		return nil, nil
	}
}

// pubsubMessage 把 Pub/Sub 消息解码为 messaging.Message。Pub/Sub 没有确认语义，绑定空确认句柄。
func pubsubMessage(destination string, m *goredis.Message) *messaging.Message {
	msg := &messaging.Message{
		Destination: destination,
		Metadata:    map[string]any{MetaChannel: m.Channel},
	}
	msg.Key, msg.Headers, msg.Payload = decodePubSub([]byte(m.Payload))
	msg.SetAcknowledger(messaging.NopAcknowledger())
	return msg
}
