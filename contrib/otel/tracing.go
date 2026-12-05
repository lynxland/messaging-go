// Package otel 为 messaging-go 提供 OpenTelemetry 链路追踪中间件。
//
// 发送中间件为每次发送创建 span，并把链路上下文注入每条消息的 Headers；
// 消费中间件为每条消息创建 span，并关联（link）到发送 span。属性与 span 命名遵循
// OpenTelemetry 消息语义约定的现行名称，见 semconv.go。
//
// 它是独立于核心包的扩展模块，接入方式：
//
//	tracing := otel.NewTracing(otel.WithSystem("kafka"))
//	producer, err := messaging.NewProducer(sender, messaging.WithSendMiddleware(tracing.Send()))
//	consumer, err := messaging.NewConsumer(receiver, messaging.WithConsumeMiddleware(tracing.Consume()))
//
// 默认使用全局的 TracerProvider 与 TextMapPropagator，且在首次创建 span 时才读取，
// 所以可以在构造之后再初始化全局配置。
package otel

import (
	"context"
	"fmt"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/lynxland/messaging-go"
)

// instrumentationName 是创建 span 时使用的 instrumentation scope 名称。
const instrumentationName = "github.com/lynxland/messaging-go/contrib/otel"

// AttributesFunc 返回要追加到 span 上的引擎相关属性，例如 Kafka 的分区号。
type AttributesFunc func(ctx context.Context, msg *messaging.Message) []attribute.KeyValue

// Tracing 生成发送与消费两端的追踪中间件，由 NewTracing 创建。
type Tracing struct {
	system         string
	tracerProvider trace.TracerProvider
	propagator     propagation.TextMapPropagator
	clientID       string
	bodySize       bool
	attributes     AttributesFunc

	tracerOnce sync.Once
	tracer     trace.Tracer
}

// Option 配置 Tracing。
type Option func(*Tracing)

// WithSystem 设置 messaging.system 属性，例如 "kafka"、"redis"。未设置时记为 "unknown"。
func WithSystem(system string) Option {
	return func(t *Tracing) { t.system = system }
}

// WithTracerProvider 指定 TracerProvider，默认使用全局的。
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(t *Tracing) { t.tracerProvider = tp }
}

// WithPropagator 指定链路上下文的注入 / 提取器，默认使用全局的。
func WithPropagator(p propagation.TextMapPropagator) Option {
	return func(t *Tracing) { t.propagator = p }
}

// WithClientID 设置 messaging.client.id 属性，用于标识生产或消费消息的客户端，例如主机名。
func WithClientID(id string) Option {
	return func(t *Tracing) { t.clientID = id }
}

// WithBodySize 记录消息体大小（messaging.message.body.size）。规范里是可选项，默认不记录。
func WithBodySize() Option {
	return func(t *Tracing) { t.bodySize = true }
}

// WithAttributes 追加引擎相关的属性。在标准属性之后设置，可以覆盖同名属性。
func WithAttributes(fn AttributesFunc) Option {
	return func(t *Tracing) { t.attributes = fn }
}

// NewTracing 创建 Tracing。
func NewTracing(opts ...Option) *Tracing {
	t := &Tracing{system: "unknown"}
	for _, opt := range opts {
		opt(t)
	}
	return t
}

// Send 返回发送中间件。
//
// 每次发送对应一个 span（名为 "send <目的地>"，类型 Producer），并把当前链路上下文注入
// 每条消息的 Headers，消费端据此关联到这次发送。已经带着链路上下文的消息不会被覆盖，
// span 会关联到消息里原有的上下文。
func (t *Tracing) Send() messaging.SendMiddleware {
	return func(next messaging.SendFunc) messaging.SendFunc {
		return func(ctx context.Context, destination string, msgs ...*messaging.Message) error {
			if len(msgs) == 0 {
				return next(ctx, destination, msgs...)
			}
			ctx, span := t.startSend(ctx, destination, msgs)
			defer span.End()

			if err := next(ctx, destination, msgs...); err != nil {
				setError(span, err)
				return err
			}
			return nil
		}
	}
}

// Consume 返回消费中间件。
//
// 每条消息对应一个 span（名为 "process <目的地>"，类型 Consumer）。消息 Headers 里的链路
// 上下文作为 span 的关联（link）而不是父 span：消费端通常运行在自己的上下文里，
// 一批消息也可能来自多个不同的发送方。
func (t *Tracing) Consume() messaging.ConsumeMiddleware {
	return func(next messaging.HandlerFunc) messaging.HandlerFunc {
		return func(ctx context.Context, msg *messaging.Message) error {
			ctx, span := t.startProcess(ctx, msg)
			defer span.End()

			if err := next(ctx, msg); err != nil {
				setError(span, err)
				return err
			}
			return nil
		}
	}
}

func (t *Tracing) startSend(ctx context.Context, destination string, msgs []*messaging.Message) (context.Context, trace.Span) {
	prop := t.resolvePropagator()

	// 已经带着链路上下文的消息不覆盖，改为关联到它原有的上下文。
	var links []trace.Link
	for _, msg := range msgs {
		if link, ok := linkToMessageContext(prop, ctx, msg); ok {
			links = append(links, link)
		}
	}

	attrs := []attribute.KeyValue{
		messagingSystemKey.String(t.system),
		messagingOperationTypeKey.String(operationTypeSend),
		messagingDestinationNameKey.String(destination),
	}
	if len(msgs) == 1 {
		attrs = appendMessageID(attrs, msgs[0])
	} else {
		attrs = append(attrs, messagingBatchMessageCountKey.Int(len(msgs)))
	}
	attrs = t.appendClient(attrs)
	if len(msgs) == 1 {
		attrs = t.appendMessageAttrs(attrs, ctx, msgs[0])
	}

	ctx, span := t.resolveTracer().Start(ctx, operationTypeSend+" "+destination,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attrs...),
		trace.WithLinks(links...),
	)

	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		if msg.Headers == nil {
			msg.Headers = messaging.Headers{}
		}
		if !hasPropagationFields(prop, msg.Headers) {
			prop.Inject(ctx, msg.Headers)
		}
	}
	return ctx, span
}

func (t *Tracing) startProcess(ctx context.Context, msg *messaging.Message) (context.Context, trace.Span) {
	prop := t.resolvePropagator()

	var links []trace.Link
	if link, ok := linkToMessageContext(prop, ctx, msg); ok {
		links = append(links, link)
	}

	attrs := []attribute.KeyValue{
		messagingSystemKey.String(t.system),
		messagingOperationTypeKey.String(operationTypeProcess),
		messagingDestinationNameKey.String(msg.Destination),
	}
	attrs = appendMessageID(attrs, msg)
	attrs = t.appendClient(attrs)
	attrs = t.appendMessageAttrs(attrs, ctx, msg)

	return t.resolveTracer().Start(ctx, operationTypeProcess+" "+msg.Destination,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attrs...),
		trace.WithLinks(links...),
	)
}

// appendMessageID 在消息带有 id 消息头时记录 messaging.message.id。
func appendMessageID(attrs []attribute.KeyValue, msg *messaging.Message) []attribute.KeyValue {
	if msg == nil || msg.Headers == nil {
		return attrs
	}
	if id := msg.Headers[messaging.HeaderID]; id != "" {
		attrs = append(attrs, messagingMessageIDKey.String(id))
	}
	return attrs
}

func (t *Tracing) appendClient(attrs []attribute.KeyValue) []attribute.KeyValue {
	if t.clientID != "" {
		attrs = append(attrs, messagingClientIDKey.String(t.clientID))
	}
	return attrs
}

// appendMessageAttrs 追加可选的消息体大小与引擎相关属性。
func (t *Tracing) appendMessageAttrs(attrs []attribute.KeyValue, ctx context.Context, msg *messaging.Message) []attribute.KeyValue {
	if t.bodySize && msg != nil {
		attrs = append(attrs, messagingMessageBodySizeKey.Int(len(msg.Payload)))
	}
	if t.attributes != nil && msg != nil {
		attrs = append(attrs, t.attributes(ctx, msg)...)
	}
	return attrs
}

// linkToMessageContext 在消息 Headers 带有有效的链路上下文时返回指向它的 link。
func linkToMessageContext(prop propagation.TextMapPropagator, ctx context.Context, msg *messaging.Message) (trace.Link, bool) {
	if msg == nil || msg.Headers == nil || !hasPropagationFields(prop, msg.Headers) {
		return trace.Link{}, false
	}
	remote := prop.Extract(ctx, msg.Headers)
	if !trace.SpanContextFromContext(remote).IsValid() {
		return trace.Link{}, false
	}
	return trace.LinkFromContext(remote), true
}

// hasPropagationFields 判断 Headers 里是否已经有传播器会写入的字段（例如 traceparent）。
func hasPropagationFields(prop propagation.TextMapPropagator, h messaging.Headers) bool {
	for _, field := range prop.Fields() {
		if _, ok := h[field]; ok {
			return true
		}
	}
	return false
}

// setError 按语义约定记录失败：异常事件、error.type 属性与 Error 状态。
func setError(span trace.Span, err error) {
	span.RecordError(err)
	span.SetAttributes(errorTypeKey.String(fmt.Sprintf("%T", err)))
	span.SetStatus(codes.Error, err.Error())
}

// resolveTracer 惰性创建 Tracer，保证在全局 TracerProvider 初始化之后再读取它。
func (t *Tracing) resolveTracer() trace.Tracer {
	t.tracerOnce.Do(func() {
		tp := t.tracerProvider
		if tp == nil {
			tp = otel.GetTracerProvider()
		}
		t.tracer = tp.Tracer(instrumentationName)
	})
	return t.tracer
}

func (t *Tracing) resolvePropagator() propagation.TextMapPropagator {
	if t.propagator != nil {
		return t.propagator
	}
	return otel.GetTextMapPropagator()
}
