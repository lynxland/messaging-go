package messaging

import "context"

// Sender 由具体引擎实现，负责把消息发送到目的地（kafkago.Sender / memory.Broker ...）。
//
// msgs 为空时必须返回 nil。Send 返回 nil 表示消息已被引擎接受，
// 是否落盘由引擎的持久化配置决定（例如 Kafka 的 acks）。
type Sender interface {
	Send(ctx context.Context, destination string, msgs ...*Message) error
	Close() error
}

// Receiver 由具体引擎实现，负责从目的地持续拉取消息并交给 handler 处理。
//
// Receive 会阻塞直到 ctx 被取消：正常停止时必须返回 nil；返回非 nil error 表示
// 订阅遇到无法恢复的错误（包括 handler 未能处理的失败）。
//
// 实现约定：
//   - 投递前应通过 Message.SetAcknowledger 绑定确认句柄；没有确认语义的引擎绑定 NopAcknowledger；
//   - handler 返回 nil 表示消息处理成功且已被框架确认，返回 error 表示必须停止消费；
//   - ctx 取消后不应再投递新的消息，但仍需等待在途 handler 执行完毕再返回。
type Receiver interface {
	Receive(ctx context.Context, sub Subscription, handler HandlerFunc) error
	Close() error
}

// AckMode 决定消费位移的确认方式。
type AckMode int

const (
	// AckAuto（默认）：handler 返回 nil 后由框架自动确认。
	AckAuto AckMode = iota
	// AckManual：由 handler 显式调用 Message.Ack；未 Ack 就返回会被视为处理失败。
	AckManual
)

// String 返回确认模式的名称。
func (m AckMode) String() string {
	switch m {
	case AckAuto:
		return "auto"
	case AckManual:
		return "manual"
	default:
		return "unknown"
	}
}

// Subscription 描述一条消费订阅。
type Subscription struct {
	// Destination 目的地（Topic / Stream / Channel）。
	Destination string

	// Group 消费组。同一 Group 内的消息只会被其中一个消费者处理；
	// 不支持消费组、或需要广播语义的引擎可以留空。
	Group string

	// Concurrency 并发处理数，小于等于 1 表示串行。
	//
	// Kafka 引擎下并发时按消息 Key 哈希分配到固定 worker：相同 Key 保持顺序，
	// 不同 Key 之间不保证顺序；没有 Key 的消息轮询分配。
	Concurrency int

	// AckMode 确认模式，零值即 AckAuto。
	AckMode AckMode

	// middlewares 是订阅级的消费中间件，由 WithSubscribeMiddleware 设置。
	middlewares []ConsumeMiddleware
}

// SubscribeOption 用于在订阅时调整 Subscription。
type SubscribeOption func(*Subscription)

// WithGroup 设置消费组。
func WithGroup(group string) SubscribeOption {
	return func(s *Subscription) { s.Group = group }
}

// WithConcurrency 设置并发处理数，小于等于 1 表示串行。
func WithConcurrency(n int) SubscribeOption {
	return func(s *Subscription) { s.Concurrency = n }
}

// WithAckMode 设置确认模式。
func WithAckMode(mode AckMode) SubscribeOption {
	return func(s *Subscription) { s.AckMode = mode }
}

// WithSubscribeMiddleware 为单个订阅追加消费中间件（在 Consumer 级中间件之后执行）。
func WithSubscribeMiddleware(mws ...ConsumeMiddleware) SubscribeOption {
	return func(s *Subscription) { s.middlewares = append(s.middlewares, mws...) }
}
