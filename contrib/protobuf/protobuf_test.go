package protobuf_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/protobuf"
	"github.com/lynxland/messaging-go/memory"
)

func newOrder(t *testing.T) *structpb.Struct {
	t.Helper()
	order, err := structpb.NewStruct(map[string]any{
		"id":    "o-1",
		"price": 9,
		"tags":  []any{"vip", "paid"},
	})
	if err != nil {
		t.Fatalf("NewStruct: %v", err)
	}
	return order
}

func TestMarshalerContentType(t *testing.T) {
	if got := (protobuf.Marshaler{}).ContentType(); got != protobuf.ContentType {
		t.Fatalf("content type = %q, want %q", got, protobuf.ContentType)
	}
}

func TestMarshalerRoundTrip(t *testing.T) {
	m := protobuf.Marshaler{}

	data, err := m.Marshal(newOrder(t))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got := &structpb.Struct{}
	if err := m.Unmarshal(data, got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !proto.Equal(got, newOrder(t)) {
		t.Fatalf("round trip mismatch: %v", got)
	}
}

func TestMarshalerRejectsNonProto(t *testing.T) {
	m := protobuf.Marshaler{}

	if _, err := m.Marshal(42); err == nil || !strings.Contains(err.Error(), "not a proto.Message") {
		t.Fatalf("Marshal(int) = %v, want a not-a-proto.Message error", err)
	}
	if err := m.Unmarshal(nil, new(int)); err == nil || !strings.Contains(err.Error(), "not a proto.Message") {
		t.Fatalf("Unmarshal into *int = %v, want a not-a-proto.Message error", err)
	}
	// proto.Message 由指针类型实现：按值传递生成的消息同样不行。
	if _, err := m.Marshal(wrapperspb.StringValue{Value: "o-1"}); err == nil {
		t.Fatalf("Marshal(wrapperspb.StringValue) should fail, want *wrapperspb.StringValue")
	}
	if err := m.Unmarshal(nil, wrapperspb.StringValue{}); err == nil {
		t.Fatalf("Unmarshal into wrapperspb.StringValue should fail, want *wrapperspb.StringValue")
	}
}

func TestMarshalerDecodingErrorsAreReturned(t *testing.T) {
	m := protobuf.Marshaler{}
	if err := m.Unmarshal([]byte{0xff}, &wrapperspb.StringValue{}); err == nil {
		t.Fatalf("Unmarshal(garbage) should fail")
	}
}

// receive 等待一条消息，超时则终止测试。
func receive[T any](t *testing.T, what string, ch <-chan *messaging.TypedMessage[T]) *messaging.TypedMessage[T] {
	t.Helper()
	select {
	case msg := <-ch:
		return msg
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func TestMarshalerWithProducerAndTypedSubscription(t *testing.T) {
	broker := memory.NewBroker()
	m := protobuf.Marshaler{}
	producer, err := messaging.NewProducer(broker, messaging.WithMarshaler(m))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	consumer, err := messaging.NewConsumer(broker, messaging.WithMarshaler(m))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}

	received := make(chan *messaging.TypedMessage[wrapperspb.StringValue], 1)
	err = messaging.SubscribeTyped[wrapperspb.StringValue](consumer, "orders",
		func(_ context.Context, msg *messaging.TypedMessage[wrapperspb.StringValue]) error {
			received <- msg
			return nil
		},
		messaging.WithGroup("billing"),
	)
	if err != nil {
		t.Fatalf("SubscribeTyped: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startErr := make(chan error, 1)
	go func() { startErr <- consumer.Start(ctx) }()

	order := &wrapperspb.StringValue{Value: "o-1"}
	if err := producer.MarshalAndSend(context.Background(), "orders", order, messaging.WithKey("o-1")); err != nil {
		t.Fatalf("MarshalAndSend: %v", err)
	}

	msg := receive(t, "order message", received)
	if msg.Payload.Value != "o-1" {
		t.Fatalf("payload.Value = %q, want %q", msg.Payload.Value, "o-1")
	}
	if msg.Key != "o-1" || msg.Destination != "orders" {
		t.Fatalf("unexpected message %+v", msg.Message)
	}
	if got := msg.Header(messaging.HeaderContentType); got != protobuf.ContentType {
		t.Fatalf("content type = %q, want %q", got, protobuf.ContentType)
	}
	want, _ := proto.Marshal(order)
	if string(msg.Message.Payload) != string(want) {
		t.Fatalf("raw payload = %x, want %x", msg.Message.Payload, want)
	}

	if err := consumer.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case err := <-startErr:
		if err != nil {
			t.Fatalf("Start returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for Start to return")
	}
}
