package messaging

import (
	"log/slog"
)

// settings 是 Producer 与 Consumer 共用的配置集合。
type settings struct {
	logger       *slog.Logger
	marshaler    Marshaler
	newID        func() string
	sendMws      []SendMiddleware
	consumeMws   []ConsumeMiddleware
	errorHandler ErrorHandler
}

// Option 用于配置 Producer 或 Consumer。
//
// 两者共用以保持写法一致：WithLogger / WithMarshaler 对两者都有效；
// 只对一方有意义的选项（见各项说明）对另一方无效。
type Option func(*settings)

// WithLogger 设置日志记录器，默认 slog.Default()。
func WithLogger(l *slog.Logger) Option {
	return func(s *settings) { s.logger = l }
}

// WithMarshaler 设置编解码器，默认 JSONMarshaler。
// Producer 用它编码 MarshalAndSend 的消息体；Consumer 用它解码泛型订阅的消息体。
func WithMarshaler(c Marshaler) Option {
	return func(s *settings) { s.marshaler = c }
}

// WithSendMiddleware 追加发送中间件，按声明顺序执行。仅对 Producer 有效。
func WithSendMiddleware(mws ...SendMiddleware) Option {
	return func(s *settings) { s.sendMws = append(s.sendMws, mws...) }
}

// WithConsumeMiddleware 追加消费中间件，按声明顺序执行（对 Consumer 的所有订阅生效）。仅对 Consumer 有效。
func WithConsumeMiddleware(mws ...ConsumeMiddleware) Option {
	return func(s *settings) { s.consumeMws = append(s.consumeMws, mws...) }
}

// WithErrorHandler 设置统一的失败处理函数，仅对 Consumer 有效。
//
// 默认行为是记录错误日志并停止订阅（fail-fast，保证至少一次）。
// 需要重试请配合 Retry 中间件；需要跳过或转入死信队列请让 ErrorHandler 返回 nil，
// 可直接使用 DLQErrorHandler。
func WithErrorHandler(eh ErrorHandler) Option {
	return func(s *settings) { s.errorHandler = eh }
}

// WithIDGenerator 自定义消息 ID 生成器（默认生成 UUID v4）。仅对 Producer 有效。
func WithIDGenerator(fn func() string) Option {
	return func(s *settings) { s.newID = fn }
}

// newSettings 应用选项并填充默认值。
func newSettings(opts []Option) settings {
	s := settings{
		marshaler: JSONMarshaler{},
		newID:     newMessageID,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.marshaler == nil {
		s.marshaler = JSONMarshaler{}
	}
	if s.newID == nil {
		s.newID = newMessageID
	}
	return s
}
