// Package messaging 提供与具体消息引擎无关的统一消息抽象，同时包含生产端与消费端。
//
// 核心概念：
//
//   - Message：统一的 "Payload + Headers" 消息信封，屏蔽引擎差异；
//   - Marshaler：业务对象与字节流之间的编解码，通过 content-type 解耦；
//   - Producer：生产端门面（Send / MarshalAndSend / SendBatch）；
//   - Consumer：消费端容器（Subscribe / Start / Stop），负责 Ack 协议与错误处理；
//   - Middleware：以函数链的方式实现发送/消费的横切能力。
//
// 具体引擎（Kafka、Redis 等）只需实现 Sender / Receiver 两个接口即可接入。
package messaging

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"
)

// Headers 是随消息跨引擎传递的消息头。
//
// Headers 实现了 OpenTelemetry propagation.TextMapCarrier 接口（Get / Set / Keys），
// 可直接用于链路追踪上下文的注入与提取；核心包本身不依赖 OpenTelemetry。
type Headers map[string]string

// Get 返回消息头的值，不存在时返回空串。
func (h Headers) Get(key string) string { return h[key] }

// Set 设置消息头；h 必须已初始化（非 nil）。
func (h Headers) Set(key, value string) { h[key] = value }

// Keys 返回全部消息头的键。
func (h Headers) Keys() []string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	return keys
}

// Clone 返回消息头的副本。
func (h Headers) Clone() Headers {
	out := make(Headers, len(h))
	for k, v := range h {
		out[k] = v
	}
	return out
}

// 标准消息头。
const (
	// HeaderID 消息唯一 ID。生产端发送时若缺失会自动生成一个 UUID。
	HeaderID = "id"
	// HeaderContentType 消息体的媒体类型，由 Marshaler 在编码时写入。
	HeaderContentType = "content-type"
	// HeaderTimestamp 消息发送时间（RFC3339Nano）。生产端发送时若缺失会自动填充。
	HeaderTimestamp = "timestamp"
)

// Message 是与引擎无关的统一消息信封。
//
// 前三个字段是"线上"数据，会被引擎传输；Destination / Metadata 以及确认句柄
// 仅在消费端由引擎填充，生产端发送时会忽略。
type Message struct {
	// Key 是路由键（例如 Kafka 的分区键）：相同 Key 的消息会被路由到同一分区，
	// 从而在消费端保持顺序。为空表示不使用 Key。
	Key string

	// Payload 是消息体。
	Payload []byte

	// Headers 是随消息传递的消息头。
	Headers Headers

	// Destination 是消息的来源（Topic / Stream / Channel），仅消费端有效。
	Destination string

	// Metadata 是引擎相关的只读元数据，例如 Kafka 的分区与位移。
	// 可通过引擎包提供的辅助函数（如 kafkago.Partition）类型安全地读取。
	Metadata map[string]any

	ack      Acknowledger
	ackState ackState
}

type ackState int8

const (
	ackPending ackState = iota
	ackDone
	ackNacked
)

// Ack 确认消息已处理成功。
//
// AckAuto 模式下由框架在 handler 返回后自动调用；AckManual 模式下必须由 handler
// 显式调用。成功后的重复调用（或对没有确认句柄的消息调用）是 no-op。
//
// 引擎确认失败时消息保持待确认状态，之后可以再次调用 Ack 重试；引擎尚未确认的消息
// 不会被当作已完成——否则位移会被提前提交，消息就丢了。
func (m *Message) Ack(ctx context.Context) error {
	if m.ack == nil || m.ackState != ackPending {
		return nil
	}
	if err := m.ack.Ack(ctx); err != nil {
		return err
	}
	m.ackState = ackDone
	return nil
}

// Nack 表示消息处理失败且需要重新投递。
//
// 对于 Kafka 这类基于拉取的引擎并不存在真正的"否定确认"，Nack 的实际语义是：
// 不提交该消息的位移并停止当前订阅，消息会在下次启动或重平衡后重新投递。
func (m *Message) Nack(ctx context.Context) error {
	if m.ack == nil || m.ackState != ackPending {
		return nil
	}
	m.ackState = ackNacked
	return m.ack.Nack(ctx)
}

// SetAcknowledger 绑定确认实现，供引擎的 Receiver 在投递消息前调用。
func (m *Message) SetAcknowledger(a Acknowledger) {
	m.ack = a
	m.ackState = ackPending
}

// Header 返回指定消息头的值。
func (m *Message) Header(key string) string { return m.Headers[key] }

// SetHeader 设置消息头，按需初始化 Headers。
func (m *Message) SetHeader(key, value string) {
	if m.Headers == nil {
		m.Headers = Headers{}
	}
	m.Headers[key] = value
}

// Acknowledger 由引擎实现，用于向引擎确认一条已消费的消息。
// 业务代码应使用 Message.Ack / Message.Nack，而不是直接调用本接口。
type Acknowledger interface {
	// Ack 通知引擎该消息已处理成功（例如提交位移）。
	Ack(ctx context.Context) error
	// Nack 通知引擎该消息处理失败、需要重新投递。不支持该语义的引擎可返回 nil。
	Nack(ctx context.Context) error
}

// AcknowledgerFunc 把提交函数适配为 Acknowledger，Nack 为 no-op。
// 适用于 Kafka 这类只需要提交位移的引擎。
type AcknowledgerFunc func(ctx context.Context) error

// Ack 调用被包装的函数。
func (f AcknowledgerFunc) Ack(ctx context.Context) error { return f(ctx) }

// Nack 为 no-op。
func (f AcknowledgerFunc) Nack(context.Context) error { return nil }

// NopAcknowledger 是什么都不做的确认句柄。没有确认语义的引擎（例如内存引擎、Redis Pub/Sub）
// 应当绑定它，以保持手动确认模式在各引擎下的语义一致。
func NopAcknowledger() Acknowledger {
	return AcknowledgerFunc(func(context.Context) error { return nil })
}

// MessageOption 用于在构造消息或发送时补充消息属性。
type MessageOption func(*Message)

// WithKey 设置路由键。
func WithKey(key string) MessageOption {
	return func(m *Message) { m.Key = key }
}

// WithHeader 设置单个消息头。
func WithHeader(key, value string) MessageOption {
	return func(m *Message) { m.SetHeader(key, value) }
}

// WithHeaders 批量设置消息头，相同键以后者为准。
func WithHeaders(h Headers) MessageOption {
	return func(m *Message) {
		for k, v := range h {
			m.SetHeader(k, v)
		}
	}
}

// NewMessage 创建一条出站消息。
func NewMessage(payload []byte, opts ...MessageOption) *Message {
	m := &Message{
		Payload: payload,
		Headers: Headers{},
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// newMessageID 生成 UUID v4 格式的消息 ID（不引入 uuid 依赖）。
func newMessageID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// 极少发生：退化为时间戳，保证不因 ID 生成失败而中断发送。
		return fmt.Sprintf("msg-%x", time.Now().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s", hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]), hex.EncodeToString(b[10:16]))
}
