package messaging

import "context"

// TypedMessage 是解码后的强类型消息。
//
// Payload 是已解码的业务对象；通过内嵌的 *Message 可以访问 Key、Headers、Metadata
// 以及 Ack / Nack。原始字节仍然可以通过 msg.Message.Payload 读取。
type TypedMessage[T any] struct {
	*Message

	// Payload 是解码后的业务对象。
	Payload T
}

// TypedHandler 是强类型的消息处理函数。
type TypedHandler[T any] func(ctx context.Context, msg *TypedMessage[T]) error

// HandleTyped 把强类型处理函数适配为 HandlerFunc：调用 marshaler 解码消息体后再执行 handler。
//
// 解码失败会作为普通错误返回，走统一的 ErrorHandler 流程。
func HandleTyped[T any](marshaler Marshaler, handler TypedHandler[T]) HandlerFunc {
	return func(ctx context.Context, msg *Message) error {
		var payload T
		if err := unmarshal(marshaler, msg.Payload, &payload); err != nil {
			return err
		}
		return handler(ctx, &TypedMessage[T]{Message: msg, Payload: payload})
	}
}

// SubscribeTyped 以强类型方式订阅：消息体会用 Consumer 的 Marshaler（WithMarshaler，默认 JSON）
// 解码为 T 后交给 handler。
func SubscribeTyped[T any](c *Consumer, destination string, handler TypedHandler[T], opts ...SubscribeOption) error {
	return c.Subscribe(destination, HandleTyped(c.Marshaler(), handler), opts...)
}
