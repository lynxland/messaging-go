package messaging

import (
	"context"
	"time"
)

// Producer 是生产端门面：
// 负责补全消息头、执行发送中间件，并把消息交给引擎的 Sender。
// Producer 可并发使用。
type Producer struct {
	sender    Sender
	send      SendFunc
	marshaler Marshaler
	newID     func() string
}

// NewProducer 基于引擎的 Sender 创建生产端。
func NewProducer(sender Sender, opts ...Option) (*Producer, error) {
	if sender == nil {
		return nil, ErrNilSender
	}
	s := newSettings(opts)
	return &Producer{
		sender:    sender,
		send:      chainSend(sender.Send, s.sendMws),
		marshaler: s.marshaler,
		newID:     s.newID,
	}, nil
}

// Send 发送已构造好的消息。会按需补全 id / timestamp 消息头（原地修改）。
// 没有消息时直接返回 nil，不会调用中间件与 Sender。
func (p *Producer) Send(ctx context.Context, destination string, msgs ...*Message) error {
	if destination == "" {
		return ErrEmptyDestination
	}
	if len(msgs) == 0 {
		return nil
	}
	if err := p.prepare(msgs); err != nil {
		return err
	}
	return p.send(ctx, destination, msgs...)
}

// SendBatch 批量发送，等同于 Send；引擎会利用批量能力提升吞吐（例如 Kafka 的批量写入）。
func (p *Producer) SendBatch(ctx context.Context, destination string, msgs []*Message) error {
	return p.Send(ctx, destination, msgs...)
}

// MarshalAndSend 把业务对象编码为消息体并发送。
//
// 编码器由 WithMarshaler 指定（默认 JSON），content-type 消息头会被设为编码器的媒体类型，
// 除非通过 opts 显式指定。
func (p *Producer) MarshalAndSend(ctx context.Context, destination string, payload any, opts ...MessageOption) error {
	data, err := marshal(p.marshaler, payload)
	if err != nil {
		return err
	}
	msg := NewMessage(data, opts...)
	if msg.Header(HeaderContentType) == "" {
		msg.SetHeader(HeaderContentType, p.marshaler.ContentType())
	}
	return p.Send(ctx, destination, msg)
}

// Close 关闭底层的 Sender。关闭后不可再发送。
func (p *Producer) Close() error {
	return p.sender.Close()
}

// prepare 校验消息并补全消息头。
func (p *Producer) prepare(msgs []*Message) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	for _, m := range msgs {
		if m == nil {
			return ErrNilMessage
		}
		if m.Headers == nil {
			m.Headers = Headers{}
		}
		if _, ok := m.Headers[HeaderID]; !ok {
			m.Headers[HeaderID] = p.newID()
		}
		if _, ok := m.Headers[HeaderTimestamp]; !ok {
			m.Headers[HeaderTimestamp] = now
		}
	}
	return nil
}
