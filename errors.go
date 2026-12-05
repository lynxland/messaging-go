package messaging

import "errors"

var (
	// ErrNilSender NewProducer 收到了 nil Sender。
	ErrNilSender = errors.New("messaging: sender must not be nil")
	// ErrNilReceiver NewConsumer 收到了 nil Receiver。
	ErrNilReceiver = errors.New("messaging: receiver must not be nil")
	// ErrNilMessage 消息列表中包含 nil 消息。
	ErrNilMessage = errors.New("messaging: message must not be nil")
	// ErrNilHandler 订阅时未提供处理函数。
	ErrNilHandler = errors.New("messaging: handler must not be nil")
	// ErrEmptyDestination 目的地（Topic / Stream / Channel）为空。
	ErrEmptyDestination = errors.New("messaging: destination must not be empty")
	// ErrConsumerRunning Consumer 运行期间不允许再订阅。
	ErrConsumerRunning = errors.New("messaging: cannot subscribe while the consumer is running")
	// ErrAlreadyStarted Consumer 已经 Start，不能重复 Start。
	ErrAlreadyStarted = errors.New("messaging: consumer already started")
	// ErrConsumerClosed Consumer 已停止，不可再次 Start。
	ErrConsumerClosed = errors.New("messaging: consumer is closed")
	// ErrNoSubscriptions Consumer 没有任何订阅。
	ErrNoSubscriptions = errors.New("messaging: consumer has no subscriptions")
	// ErrNacked 手动确认模式下 handler 对消息调用了 Nack。
	ErrNacked = errors.New("messaging: message nacked")
	// ErrNotAcknowledged 手动确认模式下 handler 返回时既未 Ack 也未 Nack。
	ErrNotAcknowledged = errors.New("messaging: message was neither acknowledged nor nacked in manual ack mode")
	// ErrSubscriptionStopped 某个订阅的 Receive 在未被要求停止时自行退出。
	ErrSubscriptionStopped = errors.New("messaging: subscription stopped unexpectedly")
	// ErrNoRoute 路由器没有匹配到对应的 Sender 或 Receiver，且未设置兜底目标。
	ErrNoRoute = errors.New("messaging: no route matched destination")
)
