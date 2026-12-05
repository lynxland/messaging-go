package messaging

import (
	"context"
	"slices"
)

// HandlerFunc 是消费一条消息的处理函数。返回非 nil error 表示处理失败，
// 会交给 ErrorHandler 处理（见 Consumer）。
type HandlerFunc func(ctx context.Context, msg *Message) error

// ErrorHandler 处理 handler 未能成功处理的消息。
//
// 返回 nil 表示失败已被妥善处理（例如已投递到死信队列），消息将被确认；
// 返回非 nil 表示无法处理，当前订阅会停止并在下次启动后重新投递该消息。
type ErrorHandler func(ctx context.Context, msg *Message, err error) error

// SendFunc 是引擎发送函数的签名，也是发送中间件链的末端形态。
type SendFunc func(ctx context.Context, destination string, msgs ...*Message) error

// ConsumeMiddleware 包装消费处理函数，采用 net/http 风格的函数链，
// 用于实现重试、恢复、日志、链路追踪等横切能力。
//
//	mw := func(next messaging.HandlerFunc) messaging.HandlerFunc {
//	    return func(ctx context.Context, msg *messaging.Message) error {
//	        // before
//	        err := next(ctx, msg)
//	        // after
//	        return err
//	    }
//	}
type ConsumeMiddleware func(next HandlerFunc) HandlerFunc

// SendMiddleware 包装发送函数。
type SendMiddleware func(next SendFunc) SendFunc

// chainConsume 按 mws 的声明顺序包裹 handler：先声明的中间件在最外层。
func chainConsume(h HandlerFunc, mws []ConsumeMiddleware) HandlerFunc {
	for _, mw := range slices.Backward(mws) {
		h = mw(h)
	}
	return h
}

// chainSend 按 mws 的声明顺序包裹 send：先声明的中间件在最外层。
func chainSend(send SendFunc, mws []SendMiddleware) SendFunc {
	for _, mw := range slices.Backward(mws) {
		send = mw(send)
	}
	return send
}
