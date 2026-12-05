package messaging_test

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/memory"
)

var errBoom = errors.New("boom")

type order struct {
	ID    string `json:"id"`
	Price int    `json:"price"`
}

// testLogger 把日志输出到 t.Log，便于排查失败的用例。
func testLogger(t *testing.T) *slog.Logger {
	t.Helper()
	return slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

// startConsumer 在后台启动 consumer，返回其 Start 的结果通道。
func startConsumer(t *testing.T, c *messaging.Consumer) <-chan error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() { errCh <- c.Start(context.Background()) }()
	return errCh
}

// waitUntil 轮询直到 cond 为真或超时。
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func stopConsumer(t *testing.T, c *messaging.Consumer) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.Stop(ctx)
}

func receive[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func TestConsumerTypedEndToEnd(t *testing.T) {
	broker := memory.NewBroker()
	producer, err := messaging.NewProducer(broker, messaging.WithLogger(testLogger(t)))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	consumer, err := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}

	received := make(chan *messaging.TypedMessage[order], 1)
	err = messaging.SubscribeTyped[order](consumer, "orders", func(_ context.Context, msg *messaging.TypedMessage[order]) error {
		received <- msg
		return nil
	}, messaging.WithGroup("billing"))
	if err != nil {
		t.Fatalf("SubscribeTyped: %v", err)
	}
	startErr := startConsumer(t, consumer)

	// 发送早于订阅生效也没关系：memory 引擎会暂存消息。
	err = producer.MarshalAndSend(context.Background(), "orders", order{ID: "o-1", Price: 9}, messaging.WithKey("o-1"))
	if err != nil {
		t.Fatalf("MarshalAndSend: %v", err)
	}

	msg := receive(t, "order message", received)
	if msg.Payload != (order{ID: "o-1", Price: 9}) {
		t.Fatalf("payload = %+v", msg.Payload)
	}
	if msg.Key != "o-1" || msg.Destination != "orders" || msg.Header(messaging.HeaderContentType) != messaging.ContentTypeJSON {
		t.Fatalf("unexpected message %+v", msg.Message)
	}
	if string(msg.Message.Payload) != `{"id":"o-1","price":9}` {
		t.Fatalf("raw payload = %s", msg.Message.Payload)
	}

	if err := stopConsumer(t, consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := receive(t, "Start to return", startErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
	// Stop 返回后 Receiver 已被关闭。
	if err := broker.Send(context.Background(), "orders", messaging.NewMessage(nil)); !errors.Is(err, memory.ErrClosed) {
		t.Fatalf("receiver should be closed after Stop, got %v", err)
	}
}

func TestConsumerGroupsEachReceiveAllMessages(t *testing.T) {
	broker := memory.NewBroker()
	producer, _ := messaging.NewProducer(broker)
	billing, audit := make(chan string, 1), make(chan string, 1)

	for _, tc := range []struct {
		group string
		ch    chan string
	}{{"billing", billing}, {"audit", audit}} {
		consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
		ch := tc.ch
		_ = consumer.Subscribe("orders", func(_ context.Context, m *messaging.Message) error {
			ch <- string(m.Payload)
			return nil
		}, messaging.WithGroup(tc.group))
		defer func() { _ = stopConsumer(t, consumer) }()
		startConsumer(t, consumer)
	}
	// 消费者的注册是异步的：等两组都就绪后再发送。
	if err := broker.WaitSubscribed(context.Background(), "orders", 2); err != nil {
		t.Fatalf("WaitSubscribed: %v", err)
	}

	if err := producer.Send(context.Background(), "orders", messaging.NewMessage([]byte("m1"))); err != nil {
		t.Fatalf("Send: %v", err)
	}
	for _, ch := range []chan string{billing, audit} {
		if got := receive(t, "message", ch); got != "m1" {
			t.Fatalf("group received %q", got)
		}
	}
}

func TestConsumerStopsOnHandlerError(t *testing.T) {
	broker := memory.NewBroker()
	producer, _ := messaging.NewProducer(broker)
	consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))

	var mu sync.Mutex
	var processed []string
	_ = consumer.Subscribe("orders", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		processed = append(processed, string(m.Payload))
		mu.Unlock()
		if string(m.Payload) == "bad" {
			return errBoom
		}
		return nil
	})
	startErr := startConsumer(t, consumer)

	_ = producer.SendBatch(context.Background(), "orders", []*messaging.Message{
		messaging.NewMessage([]byte("good-1")), messaging.NewMessage([]byte("bad")), messaging.NewMessage([]byte("good-2")),
	})

	if err := receive(t, "consumer to stop", startErr); !errors.Is(err, errBoom) {
		t.Fatalf("Start = %v, want %v", err, errBoom)
	}
	mu.Lock()
	got := slices.Clone(processed)
	mu.Unlock()
	// 串行消费：失败消息之后的消息不得再被处理。
	if !reflect.DeepEqual(got, []string{"good-1", "bad"}) {
		t.Fatalf("processed = %v", got)
	}
}

func TestConsumerErrorHandlerCanResolveFailure(t *testing.T) {
	broker := memory.NewBroker()
	producer, _ := messaging.NewProducer(broker)

	var handled atomic.Int32
	var mu sync.Mutex
	var processed []string
	consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)), messaging.WithErrorHandler(
		func(_ context.Context, _ *messaging.Message, err error) error {
			if !errors.Is(err, errBoom) {
				t.Errorf("unexpected error %v", err)
			}
			handled.Add(1)
			return nil
		},
	))
	_ = consumer.Subscribe("orders", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		processed = append(processed, string(m.Payload))
		mu.Unlock()
		if string(m.Payload) == "bad" {
			return errBoom
		}
		return nil
	})
	startErr := startConsumer(t, consumer)

	_ = producer.SendBatch(context.Background(), "orders", []*messaging.Message{
		messaging.NewMessage([]byte("bad")), messaging.NewMessage([]byte("good")),
	})
	waitUntil(t, "both messages to be processed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(processed) == 2
	})
	if n := handled.Load(); n != 1 {
		t.Fatalf("error handler called %d times", n)
	}
	if err := stopConsumer(t, consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := receive(t, "Start to return", startErr); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
}

func TestConsumerManualAck(t *testing.T) {
	t.Run("explicit ack keeps consuming", func(t *testing.T) {
		broker := memory.NewBroker()
		producer, _ := messaging.NewProducer(broker)
		var ackErr error
		done := make(chan struct{}, 2)
		consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
		_ = consumer.Subscribe("orders", func(ctx context.Context, m *messaging.Message) error {
			ackErr = m.Ack(ctx)
			done <- struct{}{}
			return nil
		}, messaging.WithAckMode(messaging.AckManual))
		startErr := startConsumer(t, consumer)
		_ = producer.SendBatch(context.Background(), "orders", []*messaging.Message{messaging.NewMessage(nil), messaging.NewMessage(nil)})
		receive(t, "first message", done)
		receive(t, "second message", done)
		if ackErr != nil {
			t.Fatalf("Ack: %v", ackErr)
		}
		if err := stopConsumer(t, consumer); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := receive(t, "Start to return", startErr); err != nil {
			t.Fatalf("Start = %v, want nil", err)
		}
	})

	t.Run("returning without ack fails the message", func(t *testing.T) {
		broker := memory.NewBroker()
		producer, _ := messaging.NewProducer(broker)
		consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
		_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil }, messaging.WithAckMode(messaging.AckManual))
		startErr := startConsumer(t, consumer)
		_ = producer.Send(context.Background(), "orders", messaging.NewMessage(nil))
		if err := receive(t, "consumer to stop", startErr); !errors.Is(err, messaging.ErrNotAcknowledged) {
			t.Fatalf("Start = %v, want %v", err, messaging.ErrNotAcknowledged)
		}
	})

	t.Run("nack fails the message", func(t *testing.T) {
		// 无论哪种确认模式，Nack 都表示处理失败：否则消息既不会提交、也不会重新投递。
		for _, mode := range []messaging.AckMode{messaging.AckAuto, messaging.AckManual} {
			broker := memory.NewBroker()
			producer, _ := messaging.NewProducer(broker)
			consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
			_ = consumer.Subscribe("orders", func(ctx context.Context, m *messaging.Message) error {
				return m.Nack(ctx)
			}, messaging.WithAckMode(mode))
			startErr := startConsumer(t, consumer)
			_ = producer.Send(context.Background(), "orders", messaging.NewMessage(nil))
			if err := receive(t, "consumer to stop", startErr); !errors.Is(err, messaging.ErrNacked) {
				t.Fatalf("mode %v: Start = %v, want %v", mode, err, messaging.ErrNacked)
			}
		}
	})

	t.Run("error handler may ack a failed message", func(t *testing.T) {
		broker := memory.NewBroker()
		producer, _ := messaging.NewProducer(broker)
		var calls atomic.Int32
		consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)), messaging.WithErrorHandler(
			func(ctx context.Context, m *messaging.Message, _ error) error { return m.Ack(ctx) },
		))
		_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error {
			calls.Add(1)
			return errBoom
		}, messaging.WithAckMode(messaging.AckManual))
		startErr := startConsumer(t, consumer)
		_ = producer.Send(context.Background(), "orders", messaging.NewMessage(nil))
		waitUntil(t, "message to be handled", func() bool { return calls.Load() == 1 })
		if err := stopConsumer(t, consumer); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := receive(t, "Start to return", startErr); err != nil {
			t.Fatalf("Start = %v, want nil", err)
		}
	})
}

func TestConsumerStopWaitsForInFlightMessage(t *testing.T) {
	broker := memory.NewBroker()
	producer, _ := messaging.NewProducer(broker)
	started, release := make(chan struct{}), make(chan struct{})
	var completed atomic.Bool
	consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
	_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error {
		close(started)
		<-release
		completed.Store(true)
		return nil
	})
	startErr := startConsumer(t, consumer)
	_ = producer.Send(context.Background(), "orders", messaging.NewMessage(nil))
	receive(t, "handler to start", started)

	// Stop 期间 handler 仍在执行：release 之后 handler 才会完成。
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(release)
	}()
	if err := stopConsumer(t, consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if !completed.Load() {
		t.Fatalf("Stop must wait for the in-flight handler to finish")
	}
	if err := receive(t, "Start to return", startErr); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
}

func TestConsumerStopTimesOut(t *testing.T) {
	broker := memory.NewBroker()
	producer, _ := messaging.NewProducer(broker)
	started, release := make(chan struct{}), make(chan struct{})
	consumer, _ := messaging.NewConsumer(broker, messaging.WithLogger(testLogger(t)))
	_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error {
		close(started)
		<-release
		return nil
	})
	startErr := startConsumer(t, consumer)
	_ = producer.Send(context.Background(), "orders", messaging.NewMessage(nil))
	receive(t, "handler to start", started)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := consumer.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop = %v, want deadline exceeded", err)
	}

	close(release)
	if err := receive(t, "Start to return", startErr); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
}

// fakeReceiver 把订阅交给调用方，并按指令结束 Receive。
type fakeReceiver struct {
	registrations chan registration
	failDest      string        // 非 nil 时：该目的地立即返回 err，其余目的地阻塞到 ctx 取消
	unblock       chan struct{} // 非 nil 时：关闭后 Receive 立即返回 err
	err           error
	mu            sync.Mutex
	closed        int
}

type registration struct {
	sub     messaging.Subscription
	handler messaging.HandlerFunc
}

func newFakeReceiver() *fakeReceiver {
	return &fakeReceiver{registrations: make(chan registration, 4)}
}

func (f *fakeReceiver) Receive(ctx context.Context, sub messaging.Subscription, handler messaging.HandlerFunc) error {
	f.registrations <- registration{sub: sub, handler: handler}
	if sub.Destination == f.failDest {
		return f.err
	}
	select {
	case <-ctx.Done():
		return nil
	case <-f.unblock:
		return f.err
	}
}

func (f *fakeReceiver) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
	return nil
}

func (f *fakeReceiver) closeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

func TestConsumerSubscribeBuildsSubscription(t *testing.T) {
	receiver := newFakeReceiver()
	consumer, _ := messaging.NewConsumer(receiver, messaging.WithLogger(testLogger(t)))

	err := consumer.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil },
		messaging.WithGroup("billing"),
		messaging.WithConcurrency(4),
		messaging.WithAckMode(messaging.AckManual),
	)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	// 默认值：串行 + 自动确认。
	_ = consumer.Subscribe("plain", func(context.Context, *messaging.Message) error { return nil })
	startErr := startConsumer(t, consumer)

	// 两个订阅的注册顺序是随机的，按目的地取用。
	regs := map[string]registration{}
	for len(regs) < 2 {
		r := receive(t, "subscription", receiver.registrations)
		regs[r.sub.Destination] = r
	}
	first, plain := regs["orders"], regs["plain"]
	if first.sub.Group != "billing" || first.sub.Concurrency != 4 || first.sub.AckMode != messaging.AckManual {
		t.Fatalf("subscription = %+v", first.sub)
	}
	if plain.sub.Concurrency != 1 || plain.sub.AckMode != messaging.AckAuto {
		t.Fatalf("default subscription = %+v", plain.sub)
	}

	if err := stopConsumer(t, consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := receive(t, "Start to return", startErr); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
}

func TestConsumerLifecycleErrors(t *testing.T) {
	receiver := newFakeReceiver()
	consumer, _ := messaging.NewConsumer(receiver, messaging.WithLogger(testLogger(t)))
	handler := func(context.Context, *messaging.Message) error { return nil }

	if err := consumer.Subscribe("", handler); !errors.Is(err, messaging.ErrEmptyDestination) {
		t.Fatalf("empty destination: %v", err)
	}
	if err := consumer.Subscribe("orders", nil); !errors.Is(err, messaging.ErrNilHandler) {
		t.Fatalf("nil handler: %v", err)
	}
	if err := consumer.Subscribe("orders", handler); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	startErr := startConsumer(t, consumer)
	receive(t, "consumer to start", receiver.registrations)
	if err := consumer.Subscribe("orders", handler); !errors.Is(err, messaging.ErrConsumerRunning) {
		t.Fatalf("subscribe after start: %v", err)
	}
	if err := consumer.Start(context.Background()); !errors.Is(err, messaging.ErrAlreadyStarted) {
		t.Fatalf("double start: %v", err)
	}
	if err := stopConsumer(t, consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := receive(t, "Start to return", startErr); err != nil {
		t.Fatalf("Start = %v, want nil", err)
	}
	if err := consumer.Subscribe("orders", handler); !errors.Is(err, messaging.ErrConsumerClosed) {
		t.Fatalf("subscribe after stop: %v", err)
	}
	if err := consumer.Start(context.Background()); !errors.Is(err, messaging.ErrConsumerClosed) {
		t.Fatalf("restart after stop: %v", err)
	}
	if err := consumer.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop = %v, want nil", err)
	}
}

func TestConsumerStopBeforeStart(t *testing.T) {
	receiver := newFakeReceiver()
	consumer, _ := messaging.NewConsumer(receiver)
	_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil })

	if err := consumer.Stop(context.Background()); err != nil {
		t.Fatalf("Stop before Start: %v", err)
	}
	// 重复 Stop 必须幂等：从未 Start 的 Consumer 上 stopCh 尚未创建，不能 close(nil)。
	if err := consumer.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop before Start: %v", err)
	}
	if err := consumer.Start(context.Background()); !errors.Is(err, messaging.ErrConsumerClosed) {
		t.Fatalf("Start after Stop = %v", err)
	}
	if n := receiver.closeCount(); n != 0 {
		t.Fatalf("receiver must stay open when the consumer never started, closed %d times", n)
	}
}

func TestConsumerStartWithoutSubscriptions(t *testing.T) {
	receiver := newFakeReceiver()
	consumer, _ := messaging.NewConsumer(receiver)
	if err := consumer.Start(context.Background()); !errors.Is(err, messaging.ErrNoSubscriptions) {
		t.Fatalf("Start = %v, want %v", err, messaging.ErrNoSubscriptions)
	}
}

func TestConsumerSubscriptionStopsUnexpectedly(t *testing.T) {
	receiver := newFakeReceiver()
	receiver.unblock = make(chan struct{})
	close(receiver.unblock)
	consumer, _ := messaging.NewConsumer(receiver, messaging.WithLogger(testLogger(t)))
	_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil })

	if err := consumer.Start(context.Background()); !errors.Is(err, messaging.ErrSubscriptionStopped) {
		t.Fatalf("Start = %v, want %v", err, messaging.ErrSubscriptionStopped)
	}
	if n := receiver.closeCount(); n != 1 {
		t.Fatalf("receiver closed %d times, want 1", n)
	}
}

// errorsByDestination 让每个目的地返回各自的错误，用来验证多条订阅同时失败时
// Start 是否把每个原因都报出来。
type errorsByDestination map[string]error

func (e errorsByDestination) Receive(_ context.Context, sub messaging.Subscription, _ messaging.HandlerFunc) error {
	return e[sub.Destination]
}

func (e errorsByDestination) Close() error { return nil }

func TestConsumerReportsEverySubscriptionError(t *testing.T) {
	errAuth := errors.New("auth failed")
	errGone := errors.New("topic deleted")
	consumer, _ := messaging.NewConsumer(errorsByDestination{"orders": errAuth, "payments": errGone},
		messaging.WithLogger(testLogger(t)))
	noop := func(context.Context, *messaging.Message) error { return nil }
	_ = consumer.Subscribe("orders", noop)
	_ = consumer.Subscribe("payments", noop)

	err := consumer.Start(context.Background())
	// 两条订阅因不同原因失败：只报第一个会让排障走错方向，调用方必须能通过 errors.Is 看到每一个。
	if !errors.Is(err, errAuth) {
		t.Fatalf("Start = %v, want it to contain %v", err, errAuth)
	}
	if !errors.Is(err, errGone) {
		t.Fatalf("Start = %v, want it to contain %v", err, errGone)
	}
}

func TestConsumerPropagatesSubscriptionError(t *testing.T) {
	receiver := newFakeReceiver()
	receiver.unblock = make(chan struct{})
	close(receiver.unblock)
	receiver.err = errBoom
	consumer, _ := messaging.NewConsumer(receiver, messaging.WithLogger(testLogger(t)))
	_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil })

	if err := consumer.Start(context.Background()); !errors.Is(err, errBoom) {
		t.Fatalf("Start = %v, want %v", err, errBoom)
	}
	if n := receiver.closeCount(); n != 1 {
		t.Fatalf("receiver closed %d times, want 1", n)
	}
}

func TestConsumerStopsOtherSubscriptionsWhenOneFails(t *testing.T) {
	receiver := newFakeReceiver()
	receiver.failDest, receiver.err = "bad", errBoom // bad 立即失败；good 一直阻塞到被取消
	consumer, _ := messaging.NewConsumer(receiver, messaging.WithLogger(testLogger(t)))
	handler := func(context.Context, *messaging.Message) error { return nil }
	_ = consumer.Subscribe("bad", handler)
	_ = consumer.Subscribe("good", handler)

	startErr := startConsumer(t, consumer)
	// good 一直阻塞：若 Start 不能随 bad 的失败而停止，这里会超时。
	if err := receive(t, "Start to return", startErr); !errors.Is(err, errBoom) {
		t.Fatalf("Start = %v, want %v", err, errBoom)
	}
	if n := receiver.closeCount(); n != 1 {
		t.Fatalf("receiver closed %d times, want 1", n)
	}
}

func TestConsumerMiddlewareOrder(t *testing.T) {
	receiver := newFakeReceiver()
	var mu sync.Mutex
	var order []string
	record := func(name string) messaging.ConsumeMiddleware {
		return func(next messaging.HandlerFunc) messaging.HandlerFunc {
			return func(ctx context.Context, msg *messaging.Message) error {
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
				return next(ctx, msg)
			}
		}
	}
	consumer, _ := messaging.NewConsumer(receiver, messaging.WithLogger(testLogger(t)),
		messaging.WithConsumeMiddleware(record("consumer-1"), record("consumer-2")))
	_ = consumer.Subscribe("orders", func(context.Context, *messaging.Message) error {
		mu.Lock()
		order = append(order, "handler")
		mu.Unlock()
		return nil
	}, messaging.WithSubscribeMiddleware(record("sub-1"), record("sub-2")))
	startErr := startConsumer(t, consumer)

	reg := receive(t, "subscription", receiver.registrations)
	if err := reg.handler(context.Background(), messaging.NewMessage(nil)); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if err := stopConsumer(t, consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	_ = receive(t, "Start to return", startErr)

	want := []string{"consumer-1", "consumer-2", "sub-1", "sub-2", "handler"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
}

func TestNewConsumerNilReceiver(t *testing.T) {
	if _, err := messaging.NewConsumer(nil); !errors.Is(err, messaging.ErrNilReceiver) {
		t.Fatalf("NewConsumer(nil) = %v", err)
	}
}
