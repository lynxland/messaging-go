package messaging

import (
	"context"
	"errors"
	"regexp"
	"testing"
)

type countingAck struct{ acks, nacks int }

func (c *countingAck) Ack(context.Context) error  { c.acks++; return nil }
func (c *countingAck) Nack(context.Context) error { c.nacks++; return nil }

// flakyAck 前.failures 次 Ack 返回错误，之后成功。
type flakyAck struct {
	failures int
	acks     int
}

func (f *flakyAck) Ack(context.Context) error {
	f.acks++
	if f.acks <= f.failures {
		return errAckEngine
	}
	return nil
}

func (f *flakyAck) Nack(context.Context) error { return nil }

var errAckEngine = errors.New("engine ack failed")

func TestMessageAckRetriesAfterEngineFailure(t *testing.T) {
	ack := &flakyAck{failures: 1}
	msg := NewMessage([]byte("x"))
	msg.SetAcknowledger(ack)

	// 第一次：引擎报错，消息必须仍处于待确认状态。
	if err := msg.Ack(context.Background()); !errors.Is(err, errAckEngine) {
		t.Fatalf("first Ack = %v, want %v", err, errAckEngine)
	}
	// 第二次：引擎恢复，确认必须真正到达引擎，而不是被"已确认"的状态吞掉。
	if err := msg.Ack(context.Background()); err != nil {
		t.Fatalf("second Ack: %v", err)
	}
	if ack.acks != 2 {
		t.Fatalf("engine Ack called %d times, want 2: a failed Ack must leave the message retryable", ack.acks)
	}
	// 成功之后的重复调用保持幂等。
	if err := msg.Ack(context.Background()); err != nil {
		t.Fatalf("third Ack: %v", err)
	}
	if ack.acks != 2 {
		t.Fatalf("engine Ack called %d times after success, want 2", ack.acks)
	}
}

func TestMessageAckIsIdempotent(t *testing.T) {
	ack := &countingAck{}
	msg := NewMessage([]byte("x"))
	msg.SetAcknowledger(ack)

	for range 3 {
		if err := msg.Ack(context.Background()); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	if err := msg.Nack(context.Background()); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	if ack.acks != 1 || ack.nacks != 0 {
		t.Fatalf("expected exactly one Ack and no Nack, got acks=%d nacks=%d", ack.acks, ack.nacks)
	}
}

func TestMessageNackWinsOverLaterAck(t *testing.T) {
	ack := &countingAck{}
	msg := NewMessage([]byte("x"))
	msg.SetAcknowledger(ack)

	_ = msg.Nack(context.Background())
	_ = msg.Ack(context.Background())

	if ack.acks != 0 || ack.nacks != 1 {
		t.Fatalf("expected exactly one Nack and no Ack, got acks=%d nacks=%d", ack.acks, ack.nacks)
	}
}

func TestMessageWithoutAcknowledger(t *testing.T) {
	msg := NewMessage([]byte("x"))
	if err := msg.Ack(context.Background()); err != nil {
		t.Fatalf("Ack without acknowledger: %v", err)
	}
	if err := msg.Nack(context.Background()); err != nil {
		t.Fatalf("Nack without acknowledger: %v", err)
	}
}

func TestAcknowledgerFunc(t *testing.T) {
	calls := 0
	var a Acknowledger = AcknowledgerFunc(func(context.Context) error {
		calls++
		return nil
	})
	_ = a.Ack(context.Background())
	_ = a.Nack(context.Background())
	if calls != 1 {
		t.Fatalf("expected Ack to call the function exactly once, got %d", calls)
	}
}

func TestHeaders(t *testing.T) {
	h := Headers{}
	h.Set("a", "1")
	h.Set("b", "2")
	if got := h.Get("a"); got != "1" {
		t.Fatalf("Get(a) = %q", got)
	}
	if got := h.Get("missing"); got != "" {
		t.Fatalf("Get(missing) = %q", got)
	}
	if n := len(h.Keys()); n != 2 {
		t.Fatalf("Keys() returned %d keys", n)
	}

	clone := h.Clone()
	clone.Set("a", "changed")
	if h.Get("a") != "1" {
		t.Fatalf("Clone should be independent, got a=%q", h.Get("a"))
	}
}

func TestNewMessageOptions(t *testing.T) {
	msg := NewMessage(
		[]byte("body"),
		WithKey("k1"),
		WithHeader("h1", "v1"),
		WithHeader("h2", "v2"),
		WithHeaders(Headers{"h2": "overridden", "h3": "v3"}),
	)
	if string(msg.Payload) != "body" || msg.Key != "k1" {
		t.Fatalf("unexpected message %+v", msg)
	}
	want := Headers{"h1": "v1", "h2": "overridden", "h3": "v3"}
	if len(msg.Headers) != len(want) {
		t.Fatalf("headers = %v, want %v", msg.Headers, want)
	}
	for k, v := range want {
		if msg.Header(k) != v {
			t.Fatalf("header %q = %q, want %q", k, msg.Header(k), v)
		}
	}

	// 结构体字面量构造的消息：SetHeader 会按需初始化 Headers。
	raw := &Message{}
	raw.SetHeader("x", "y")
	if raw.Header("x") != "y" {
		t.Fatalf("SetHeader on a literal message did not initialize Headers")
	}
}

func TestNewMessageID(t *testing.T) {
	// UUID v4
	pattern := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := map[string]bool{}
	for range 100 {
		id := newMessageID()
		if !pattern.MatchString(id) {
			t.Fatalf("%q is not a UUID v4", id)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
	}
}
