package messaging_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/memory"
)

func TestDLQErrorHandler(t *testing.T) {
	broker := memory.NewBroker()
	producer, err := messaging.NewProducer(broker, messaging.WithLogger(testLogger(t)))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	// 主订阅：bad 消息总是失败，由 DLQErrorHandler 转入死信队列后继续消费。
	var mu sync.Mutex
	var processed []string
	main, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)),
		messaging.WithErrorHandler(messaging.DLQErrorHandler(producer, "")))
	err = main.Subscribe("orders", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		processed = append(processed, string(m.Payload))
		mu.Unlock()
		if string(m.Payload) == "bad" {
			return errBoom
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	mainErr := startConsumer(t, main)

	// 死信订阅：接收转入死信队列的消息。
	dead := make(chan *messaging.Message, 1)
	dlq, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
	err = dlq.Subscribe("orders.DLT", func(_ context.Context, m *messaging.Message) error {
		dead <- m
		return nil
	}, messaging.WithGroup("dlq"))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	dlqErr := startConsumer(t, dlq)
	for _, dest := range []string{"orders", "orders.DLT"} {
		if err := broker.WaitSubscribed(context.Background(), dest, 1); err != nil {
			t.Fatalf("WaitSubscribed: %v", err)
		}
	}

	err = producer.SendBatch(context.Background(), "orders", []*messaging.Message{
		messaging.NewMessage([]byte("bad"), messaging.WithKey("k-1"), messaging.WithHeader("origin", "svc")),
		messaging.NewMessage([]byte("good")),
	})
	if err != nil {
		t.Fatalf("SendBatch: %v", err)
	}

	got := receive(t, "dead letter", dead)
	if string(got.Payload) != "bad" || got.Key != "k-1" || got.Destination != "orders.DLT" {
		t.Fatalf("dead letter = %+v", got)
	}
	if got.Header(messaging.HeaderOriginalDestination) != "orders" || !strings.Contains(got.Header(messaging.HeaderError), errBoom.Error()) {
		t.Fatalf("dead letter headers = %v", got.Headers)
	}
	if got.Header("origin") != "svc" || got.Header(messaging.HeaderID) == "" {
		t.Fatalf("original headers must be preserved, got %v", got.Headers)
	}

	waitUntil(t, "good message to be processed after the dead letter", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(processed) == 2
	})
	for _, c := range []*messaging.Consumer{main, dlq} {
		if err := stopConsumer(t, c); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}
	// 失败消息已被 ErrorHandler 妥善处理：主订阅不应停止。
	if err := receive(t, "main consumer to return", mainErr); err != nil {
		t.Fatalf("main Start = %v, want nil", err)
	}
	if err := receive(t, "dlq consumer to return", dlqErr); err != nil {
		t.Fatalf("dlq Start = %v, want nil", err)
	}
}

func TestDLQErrorHandlerCustomDestination(t *testing.T) {
	broker := memory.NewBroker()
	producer, _ := messaging.NewProducer(broker)
	dead := make(chan *messaging.Message, 1)
	dlq, _ := messaging.NewConsumer(broker)
	_ = dlq.Subscribe("dead.letters", func(_ context.Context, m *messaging.Message) error {
		dead <- m
		return nil
	})
	startConsumer(t, dlq)

	eh := messaging.DLQErrorHandler(producer, "dead.letters")
	msg := messaging.NewMessage([]byte("x"))
	msg.Destination = "orders"
	if err := eh(context.Background(), msg, errBoom); err != nil {
		t.Fatalf("error handler = %v", err)
	}
	if got := receive(t, "dead letter", dead); got.Destination != "dead.letters" {
		t.Fatalf("dead letter destination = %q", got.Destination)
	}
	if err := stopConsumer(t, dlq); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestDLQErrorHandlerPropagatesPublishFailure(t *testing.T) {
	broker := memory.NewBroker()
	producer, _ := messaging.NewProducer(broker)
	_ = broker.Close()
	eh := messaging.DLQErrorHandler(producer, "dead.letters")
	err := eh(context.Background(), &messaging.Message{Destination: "orders"}, errBoom)
	if !errors.Is(err, memory.ErrClosed) {
		t.Fatalf("publish failure must be returned, got %v", err)
	}
}
