package memory

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/lynxland/messaging-go"
)

// consume 在后台运行一次 Receive，返回消息通道与 Receive 的结果通道。
func consume(t *testing.T, ctx context.Context, b *Broker, sub messaging.Subscription) (<-chan *messaging.Message, <-chan error) {
	t.Helper()
	msgs := make(chan *messaging.Message, 256)
	done := make(chan error, 1)
	go func() {
		done <- b.Receive(ctx, sub, func(_ context.Context, m *messaging.Message) error {
			msgs <- m
			return nil
		})
	}()
	return msgs, done
}

func receiveErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for Receive to return")
		return nil
	}
}

func receive(t *testing.T, what string, ch <-chan *messaging.Message) *messaging.Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func assertSilent(t *testing.T, what string, ch <-chan *messaging.Message) {
	t.Helper()
	select {
	case m := <-ch:
		t.Fatalf("%s must not receive anything, got %q", what, m.Payload)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestBrokerDeliversCopiesAndSetsDestination(t *testing.T) {
	broker := NewBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	msgs, _ := consume(t, ctx, broker, messaging.Subscription{Destination: "orders", Group: "g"})
	orig := messaging.NewMessage([]byte("m1"), messaging.WithKey("k"), messaging.WithHeader("h", "v"))
	if err := broker.Send(ctx, "orders", orig); err != nil {
		t.Fatalf("Send: %v", err)
	}
	got := receive(t, "message", msgs)
	if got.Destination != "orders" || got.Key != "k" || got.Header("h") != "v" {
		t.Fatalf("message = %+v", got)
	}
	// 投递的是副本，且绑定了 no-op 确认句柄。
	got.Payload[0] = 'X'
	got.SetHeader("h", "changed")
	if string(orig.Payload) != "m1" || orig.Header("h") != "v" || orig.Destination != "" {
		t.Fatalf("consumers must receive independent copies, original = %+v", orig)
	}
	if got.Metadata != nil {
		t.Fatalf("memory engine should not set metadata")
	}
	if err := got.Ack(ctx); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func TestBrokerGroupsBroadcastAndCompete(t *testing.T) {
	broker := NewBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 同一消费组两个消费者：竞争消费。
	a, aDone := consume(t, ctx, broker, messaging.Subscription{Destination: "orders", Group: "g1"})
	b, bDone := consume(t, ctx, broker, messaging.Subscription{Destination: "orders", Group: "g1"})
	// 另一消费组：收到全部消息。
	other, otherDone := consume(t, ctx, broker, messaging.Subscription{Destination: "orders", Group: "g2"})
	// 不同目的地：收不到消息。
	unrelated, _ := consume(t, ctx, broker, messaging.Subscription{Destination: "users", Group: "g1"})

	// 注册是异步的：等全部消费组就绪后再发送（同组的竞争消费者共用一个队列）。
	if err := broker.WaitSubscribed(ctx, "orders", 2); err != nil {
		t.Fatalf("WaitSubscribed: %v", err)
	}

	const n = 200
	for i := range n {
		if err := broker.Send(ctx, "orders", messaging.NewMessage([]byte(strconv.Itoa(i)))); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}

	seen := map[string]int{}
	record := func(m *messaging.Message) { seen[string(m.Payload)]++ }

	// g1 的两个消费者合计恰好收到每条消息一次。
	for range n {
		var m *messaging.Message
		select {
		case m = <-a:
		case m = <-b:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for a message on group g1")
		}
		record(m)
	}
	// g2 收到全部消息。
	for range n {
		record(receive(t, "message", other))
	}
	for i := range n {
		if seen[strconv.Itoa(i)] != 2 {
			t.Fatalf("message %d seen %d times, want exactly twice (once per group)", i, seen[strconv.Itoa(i)])
		}
	}
	assertSilent(t, "unrelated destination", unrelated)

	cancel()
	for _, done := range []<-chan error{aDone, bDone, otherDone} {
		if err := receiveErr(t, done); err != nil {
			t.Fatalf("Receive returned %v, want nil on cancel", err)
		}
	}
}

func TestBrokerStagesMessagesBeforeFirstSubscriber(t *testing.T) {
	broker := NewBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 订阅前发送的消息暂存，由第一个订阅者接收。
	if err := broker.Send(ctx, "orders", messaging.NewMessage([]byte("early"))); err != nil {
		t.Fatalf("Send: %v", err)
	}
	first, _ := consume(t, ctx, broker, messaging.Subscription{Destination: "orders", Group: "g1"})
	if got := receive(t, "staged message", first); string(got.Payload) != "early" {
		t.Fatalf("got %q", got.Payload)
	}
	// 订阅之后发送的消息正常投递，且不会再暂存给后来者。
	if err := broker.Send(ctx, "orders", messaging.NewMessage([]byte("late"))); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := receive(t, "late message", first); string(got.Payload) != "late" {
		t.Fatalf("got %q", got.Payload)
	}
	late, _ := consume(t, ctx, broker, messaging.Subscription{Destination: "orders", Group: "g2"})
	assertSilent(t, "late subscriber", late)
}

func TestBrokerReceiveReturnsHandlerError(t *testing.T) {
	broker := NewBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errFail := errors.New("fail")

	done := make(chan error, 1)
	go func() {
		done <- broker.Receive(ctx, messaging.Subscription{Destination: "orders", Group: "g", Concurrency: 3},
			func(_ context.Context, m *messaging.Message) error {
				if string(m.Payload) == "bad" {
					return errFail
				}
				return nil
			})
	}()
	if err := broker.Send(ctx, "orders", messaging.NewMessage([]byte("bad"))); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := receiveErr(t, done); !errors.Is(err, errFail) {
		t.Fatalf("Receive = %v, want %v", err, errFail)
	}
}

func TestBrokerCapacityAppliesBackpressure(t *testing.T) {
	broker := NewBroker(WithQueueCapacity(1))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	if err := broker.Send(ctx, "orders", messaging.NewMessage([]byte("m1"))); err != nil {
		t.Fatalf("Send: %v", err)
	}
	// 队列已满且没有消费者：第二条消息阻塞直到 ctx 超时。
	err := broker.Send(ctx, "orders", messaging.NewMessage([]byte("m2")))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send = %v, want deadline exceeded", err)
	}
}

func TestBrokerWaitSubscribed(t *testing.T) {
	broker := NewBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := broker.WaitSubscribed(ctx, "orders", 0); err != nil {
		t.Fatalf("WaitSubscribed(0) = %v", err)
	}
	_, _ = consume(t, ctx, broker, messaging.Subscription{Destination: "orders", Group: "g1"})
	if err := broker.WaitSubscribed(ctx, "orders", 1); err != nil {
		t.Fatalf("WaitSubscribed(1) = %v", err)
	}

	// 订阅者不足时阻塞，直到 ctx 取消。
	timeoutCtx, timeoutCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer timeoutCancel()
	if err := broker.WaitSubscribed(timeoutCtx, "orders", 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitSubscribed = %v, want deadline exceeded", err)
	}
}

func TestBrokerClosed(t *testing.T) {
	broker := NewBroker()
	ctx := context.Background()
	if err := broker.Send(ctx, "orders"); err != nil {
		t.Fatalf("Send without messages = %v", err)
	}
	if err := broker.Send(ctx, "orders", messaging.NewMessage(nil)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := broker.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := broker.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if err := broker.Send(ctx, "orders", messaging.NewMessage(nil)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Send after Close = %v, want %v", err, ErrClosed)
	}
	handler := func(context.Context, *messaging.Message) error { return nil }
	err := broker.Receive(ctx, messaging.Subscription{Destination: "orders", Group: "g"}, handler)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Receive after Close = %v, want %v", err, ErrClosed)
	}
}
