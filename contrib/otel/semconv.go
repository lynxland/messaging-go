package otel

import "go.opentelemetry.io/otel/attribute"

// 中间件使用的 OpenTelemetry 消息语义约定属性（messaging semantic conventions，v1.27 起的现行名称）。
//
// 属性名集中定义在这里，不依赖 otel 的 semconv 常量包：消息语义约定仍在演进（属性名有过
// 整体改名），跟规范对齐时只需要改这一个文件。
var (
	messagingSystemKey            = attribute.Key("messaging.system")
	messagingOperationTypeKey     = attribute.Key("messaging.operation.type")
	messagingDestinationNameKey   = attribute.Key("messaging.destination.name")
	messagingMessageIDKey         = attribute.Key("messaging.message.id")
	messagingMessageBodySizeKey   = attribute.Key("messaging.message.body.size")
	messagingClientIDKey          = attribute.Key("messaging.client.id")
	messagingBatchMessageCountKey = attribute.Key("messaging.batch.message_count")
	errorTypeKey                  = attribute.Key("error.type")
)

// messaging.operation.type 的取值。
const (
	operationTypeSend    = "send"
	operationTypeProcess = "process"
)
