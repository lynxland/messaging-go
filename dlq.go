package messaging

import (
	"context"
	"fmt"
)

// DLQ 相关的消息头。
const (
	// HeaderOriginalDestination 死信消息的原目的地。
	HeaderOriginalDestination = "dlq.original-destination"
	// HeaderError 导致消息进入死信队列的错误信息。
	HeaderError = "dlq.error"
)

// DLQErrorHandler 返回一个 ErrorHandler：把处理失败的消息投递到死信队列后视为已处理。
//
// dlqDestination 为空时使用 "<原目的地>.DLT"。死信消息保留原消息的 Key、Payload 与 Headers，
// 并追加原目的地与错误信息两个消息头。
//
// 投递失败时返回错误，订阅会停止，该消息会在下次启动后重新投递。
func DLQErrorHandler(producer *Producer, dlqDestination string) ErrorHandler {
	return func(ctx context.Context, msg *Message, err error) error {
		dest := dlqDestination
		if dest == "" {
			dest = msg.Destination + ".DLT"
		}
		dead := &Message{
			Key:     msg.Key,
			Payload: msg.Payload,
			Headers: msg.Headers.Clone(),
		}
		dead.SetHeader(HeaderOriginalDestination, msg.Destination)
		dead.SetHeader(HeaderError, err.Error())
		if sendErr := producer.Send(ctx, dest, dead); sendErr != nil {
			return fmt.Errorf("messaging: publish message to dead letter queue %q: %w", dest, sendErr)
		}
		return nil
	}
}
