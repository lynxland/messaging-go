package otel_test

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	otelapi "go.opentelemetry.io/otel"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/otel"
)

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

// newTracing 创建带 SpanRecorder 与 TraceContext 传播器的 Tracing。
func newTracing(t *testing.T, opts ...otel.Option) (*otel.Tracing, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	base := []otel.Option{
		otel.WithTracerProvider(tp),
		otel.WithPropagator(propagation.TraceContext{}),
	}
	return otel.NewTracing(append(base, opts...)...), recorder
}

// onlySpan 返回 recorder 里唯一已结束的 span。
func onlySpan(t *testing.T, recorder *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("recorded %d ended spans, want 1", len(ended))
	}
	return ended[0]
}

// attrValue 返回 span 上指定属性的值。
func attrValue(span sdktrace.ReadOnlySpan, key attribute.Key) (attribute.Value, bool) {
	for _, kv := range span.Attributes() {
		if kv.Key == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// assertAttr 断言 span 带有指定字符串属性。
func assertAttr(t *testing.T, span sdktrace.ReadOnlySpan, key attribute.Key, want string) {
	t.Helper()
	got, ok := attrValue(span, key)
	if !ok || got.AsString() != want {
		t.Fatalf("%s = %v, %v; want %q", key, got, ok, want)
	}
}

// assertNoAttr 断言 span 没有指定属性。
func assertNoAttr(t *testing.T, span sdktrace.ReadOnlySpan, key attribute.Key) {
	t.Helper()
	if got, ok := attrValue(span, key); ok {
		t.Fatalf("unexpected attribute %s = %v", key, got)
	}
}

// messageContext 提取消息 Headers 里的链路上下文。
func messageContext(msg *messaging.Message) trace.SpanContext {
	return trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), msg.Headers))
}

func newMessage(id string, payload []byte) *messaging.Message {
	msg := messaging.NewMessage(payload)
	if id != "" {
		msg.SetHeader(messaging.HeaderID, id)
	}
	return msg
}

// runSend 让 send 中间件执行 next。
func runSend(t *testing.T, tracing *otel.Tracing, ctx context.Context, next messaging.SendFunc, msgs ...*messaging.Message) error {
	t.Helper()
	return tracing.Send()(next)(ctx, "orders", msgs...)
}

var sendOK messaging.SendFunc = func(context.Context, string, ...*messaging.Message) error { return nil }

func TestSendSpan(t *testing.T) {
	tracing, recorder := newTracing(t, otel.WithSystem("kafka"))
	msgs := []*messaging.Message{newMessage("m-1", []byte("a")), newMessage("m-2", []byte("b"))}

	if err := runSend(t, tracing, context.Background(), sendOK, msgs...); err != nil {
		t.Fatalf("send: %v", err)
	}

	span := onlySpan(t, recorder)
	if span.Name() != "send orders" {
		t.Fatalf("span name = %q", span.Name())
	}
	if span.SpanKind() != trace.SpanKindProducer {
		t.Fatalf("span kind = %v", span.SpanKind())
	}
	if got := span.InstrumentationScope().Name; got != "github.com/lynxland/messaging-go/contrib/otel" {
		t.Fatalf("instrumentation scope = %q", got)
	}
	assertAttr(t, span, messagingSystemKey, "kafka")
	assertAttr(t, span, messagingOperationTypeKey, "send")
	assertAttr(t, span, messagingDestinationNameKey, "orders")
	if got, _ := attrValue(span, messagingBatchMessageCountKey); got.AsInt64() != 2 {
		t.Fatalf("%s = %v, want 2", messagingBatchMessageCountKey, got)
	}
	assertNoAttr(t, span, messagingMessageIDKey)
	assertNoAttr(t, span, messagingMessageBodySizeKey)
	assertNoAttr(t, span, messagingClientIDKey)
	if st := span.Status(); st.Code != codes.Unset {
		t.Fatalf("status = %+v, want Unset", st)
	}
	if len(span.Links()) != 0 {
		t.Fatalf("links = %v, want none", span.Links())
	}

	// 每条消息都带上了这次发送的链路上下文。
	for _, msg := range msgs {
		sc := messageContext(msg)
		if !sc.IsValid() || sc.TraceID() != span.SpanContext().TraceID() || sc.SpanID() != span.SpanContext().SpanID() {
			t.Fatalf("message context = %v, want the send span %v", sc, span.SpanContext())
		}
	}
}

func TestSendSingleMessageAttributes(t *testing.T) {
	tracing, recorder := newTracing(t, otel.WithSystem("redis"))
	if err := runSend(t, tracing, context.Background(), sendOK, newMessage("m-1", []byte("hello"))); err != nil {
		t.Fatalf("send: %v", err)
	}

	span := onlySpan(t, recorder)
	assertAttr(t, span, messagingSystemKey, "redis")
	assertAttr(t, span, messagingMessageIDKey, "m-1")
	assertNoAttr(t, span, messagingBatchMessageCountKey)
}

func TestSendKeepsExistingMessageContext(t *testing.T) {
	tracing, recorder := newTracing(t, otel.WithSystem("kafka"))

	// 消息在上游已经带着另一个 trace 的上下文。
	ctx, upstream := sdktrace.NewTracerProvider().Tracer("test").Start(context.Background(), "create orders")
	msg := newMessage("m-1", []byte("a"))
	propagation.TraceContext{}.Inject(ctx, msg.Headers)
	upstream.End()
	want := upstream.SpanContext()

	if err := runSend(t, tracing, context.Background(), sendOK, msg); err != nil {
		t.Fatalf("send: %v", err)
	}

	if got := messageContext(msg); got.TraceID() != want.TraceID() || got.SpanID() != want.SpanID() {
		t.Fatalf("message context was overwritten: %v, want %v", got, want)
	}
	span := onlySpan(t, recorder)
	links := span.Links()
	if len(links) != 1 || links[0].SpanContext.TraceID() != want.TraceID() || links[0].SpanContext.SpanID() != want.SpanID() {
		t.Fatalf("links = %v, want a link to %v", links, want)
	}
	if parent := span.Parent(); parent.IsValid() {
		t.Fatalf("parent = %v, want a root span", parent)
	}
}

func TestSendRecordsError(t *testing.T) {
	tracing, recorder := newTracing(t, otel.WithSystem("kafka"))
	errBoom := errors.New("boom")

	err := runSend(t, tracing, context.Background(),
		func(context.Context, string, ...*messaging.Message) error { return errBoom },
		newMessage("m-1", nil))
	if !errors.Is(err, errBoom) {
		t.Fatalf("send returned %v, want errBoom", err)
	}

	span := onlySpan(t, recorder)
	if st := span.Status(); st.Code != codes.Error {
		t.Fatalf("status = %+v, want Error", st)
	}
	assertAttr(t, span, errorTypeKey, "*errors.errorString")
	events := span.Events()
	if len(events) != 1 || events[0].Name != "exception" {
		t.Fatalf("events = %+v, want one exception event", events)
	}
	var exceptionMessage string
	for _, kv := range events[0].Attributes {
		if kv.Key == "exception.message" {
			exceptionMessage = kv.Value.AsString()
		}
	}
	if exceptionMessage != "boom" {
		t.Fatalf("exception.message = %q, want %q", exceptionMessage, "boom")
	}
}

func TestConsumeSpanLinksToSender(t *testing.T) {
	tracing, recorder := newTracing(t, otel.WithSystem("kafka"))

	// 先经过发送中间件，让消息带上发送 span 的上下文。
	msg := newMessage("m-1", []byte("hello"))
	if err := runSend(t, tracing, context.Background(), sendOK, msg); err != nil {
		t.Fatalf("send: %v", err)
	}
	sent := onlySpan(t, recorder)
	recorder.Reset()
	msg.Destination = "orders" // 引擎在消费端填充

	var handlerCtx context.Context
	handler := tracing.Consume()(func(ctx context.Context, _ *messaging.Message) error {
		handlerCtx = ctx
		return nil
	})
	if err := handler(context.Background(), msg); err != nil {
		t.Fatalf("handle: %v", err)
	}

	span := onlySpan(t, recorder)
	if span.Name() != "process orders" {
		t.Fatalf("span name = %q", span.Name())
	}
	if span.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("span kind = %v", span.SpanKind())
	}
	assertAttr(t, span, messagingSystemKey, "kafka")
	assertAttr(t, span, messagingOperationTypeKey, "process")
	assertAttr(t, span, messagingDestinationNameKey, "orders")
	assertAttr(t, span, messagingMessageIDKey, "m-1")

	// 发送上下文是 link 而不是 parent。
	links := span.Links()
	if len(links) != 1 || links[0].SpanContext.TraceID() != sent.SpanContext().TraceID() || links[0].SpanContext.SpanID() != sent.SpanContext().SpanID() {
		t.Fatalf("links = %v, want a link to the send span %v", links, sent.SpanContext())
	}
	if parent := span.Parent(); parent.IsValid() {
		t.Fatalf("parent = %v, want a root span", parent)
	}
	// handler 在消费 span 之下执行。
	if current := trace.SpanContextFromContext(handlerCtx); current.SpanID() != span.SpanContext().SpanID() {
		t.Fatalf("handler context = %v, want the process span", current)
	}
}

func TestConsumeWithoutMessageContext(t *testing.T) {
	tracing, recorder := newTracing(t, otel.WithSystem("kafka"))

	handler := tracing.Consume()(func(context.Context, *messaging.Message) error { return nil })
	if err := handler(context.Background(), messaging.NewMessage(nil)); err != nil {
		t.Fatalf("handle: %v", err)
	}

	span := onlySpan(t, recorder)
	if len(span.Links()) != 0 {
		t.Fatalf("links = %v, want none", span.Links())
	}
	assertNoAttr(t, span, messagingMessageIDKey)
}

func TestConsumeRecordsError(t *testing.T) {
	tracing, recorder := newTracing(t, otel.WithSystem("kafka"))
	errBoom := errors.New("boom")

	handler := tracing.Consume()(func(context.Context, *messaging.Message) error { return errBoom })
	if err := handler(context.Background(), messaging.NewMessage(nil)); !errors.Is(err, errBoom) {
		t.Fatalf("handle returned %v, want errBoom", err)
	}

	span := onlySpan(t, recorder)
	if st := span.Status(); st.Code != codes.Error {
		t.Fatalf("status = %+v, want Error", st)
	}
	assertAttr(t, span, errorTypeKey, "*errors.errorString")
}

func TestOptionalAttributes(t *testing.T) {
	tracing, recorder := newTracing(t,
		otel.WithSystem("kafka"),
		otel.WithClientID("billing-service-1"),
		otel.WithBodySize(),
		otel.WithAttributes(func(_ context.Context, msg *messaging.Message) []attribute.KeyValue {
			return []attribute.KeyValue{attribute.Int("messaging.destination.partition.id", 3)}
		}),
	)
	msg := newMessage("m-1", []byte("hello"))
	if err := runSend(t, tracing, context.Background(), sendOK, msg); err != nil {
		t.Fatalf("send: %v", err)
	}

	span := onlySpan(t, recorder)
	assertAttr(t, span, messagingClientIDKey, "billing-service-1")
	if got, _ := attrValue(span, messagingMessageBodySizeKey); got.AsInt64() != 5 {
		t.Fatalf("%s = %v, want 5", messagingMessageBodySizeKey, got)
	}
	if got, _ := attrValue(span, "messaging.destination.partition.id"); got.AsInt64() != 3 {
		t.Fatalf("partition attribute = %v, want 3", got)
	}
}

func TestDefaultsToGlobalProvidersReadLazily(t *testing.T) {
	prevTP := otelapi.GetTracerProvider()
	prevPropagator := otelapi.GetTextMapPropagator()
	t.Cleanup(func() {
		otelapi.SetTracerProvider(prevTP)
		otelapi.SetTextMapPropagator(prevPropagator)
	})

	// 先构造、后初始化全局配置。
	tracing := otel.NewTracing(otel.WithSystem("kafka"))
	recorder := tracetest.NewSpanRecorder()
	otelapi.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	otelapi.SetTextMapPropagator(propagation.TraceContext{})

	msg := newMessage("m-1", nil)
	if err := runSend(t, tracing, context.Background(), sendOK, msg); err != nil {
		t.Fatalf("send: %v", err)
	}
	assertAttr(t, onlySpan(t, recorder), messagingSystemKey, "kafka")
	if !messageContext(msg).IsValid() {
		t.Fatalf("global propagator was not used to inject the message context")
	}
}
