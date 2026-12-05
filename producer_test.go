package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// captureSender 记录收到的发送请求。
type captureSender struct {
	mu     sync.Mutex
	calls  []capturedSend
	closed bool
}

type capturedSend struct {
	dest string
	msgs []*Message
}

func (s *captureSender) Send(_ context.Context, dest string, msgs ...*Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, capturedSend{dest: dest, msgs: append([]*Message(nil), msgs...)})
	return nil
}

func (s *captureSender) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *captureSender) snapshot() []capturedSend {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]capturedSend(nil), s.calls...)
}

// testLogger 把日志输出到 t.Log，便于排查失败的用例。
func testLogger(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

func TestProducerFillsStandardHeaders(t *testing.T) {
	sender := &captureSender{}
	p, err := NewProducer(sender, WithIDGenerator(func() string { return "fixed-id" }))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	msg := NewMessage([]byte("hello"), WithKey("k"))
	if err := p.Send(context.Background(), "orders", msg); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if msg.Header(HeaderID) != "fixed-id" {
		t.Fatalf("id header = %q", msg.Header(HeaderID))
	}
	if _, err := time.Parse(time.RFC3339Nano, msg.Header(HeaderTimestamp)); err != nil {
		t.Fatalf("timestamp header %q is not RFC3339: %v", msg.Header(HeaderTimestamp), err)
	}

	// 已有的消息头保持不变。
	kept := NewMessage([]byte("x"), WithHeader(HeaderID, "custom"), WithHeader(HeaderTimestamp, "2000-01-01T00:00:00Z"))
	_ = p.Send(context.Background(), "orders", kept)
	if kept.Header(HeaderID) != "custom" || kept.Header(HeaderTimestamp) != "2000-01-01T00:00:00Z" {
		t.Fatalf("existing headers must be preserved, got %v", kept.Headers)
	}
}

func TestProducerMarshalAndSend(t *testing.T) {
	sender := &captureSender{}
	p, _ := NewProducer(sender)

	if err := p.MarshalAndSend(context.Background(), "orders", order{ID: "o-1", Price: 9},
		WithKey("o-1"), WithHeader("trace", "t1")); err != nil {
		t.Fatalf("MarshalAndSend: %v", err)
	}
	calls := sender.snapshot()
	if len(calls) != 1 || calls[0].dest != "orders" {
		t.Fatalf("unexpected calls %+v", calls)
	}
	msg := calls[0].msgs[0]
	if string(msg.Payload) != `{"id":"o-1","price":9}` {
		t.Fatalf("payload = %s", msg.Payload)
	}
	if msg.Key != "o-1" || msg.Header("trace") != "t1" || msg.Header(HeaderContentType) != ContentTypeJSON {
		t.Fatalf("unexpected message %+v", msg)
	}

	// 显式指定的 content-type 优先。
	_ = p.MarshalAndSend(context.Background(), "orders", order{}, WithHeader(HeaderContentType, "application/vnd.order+json"))
	if got := sender.snapshot()[1].msgs[0].Header(HeaderContentType); got != "application/vnd.order+json" {
		t.Fatalf("content-type = %q", got)
	}

	// RawMarshaler：字节原样透传。
	raw, _ := NewProducer(sender, WithMarshaler(RawMarshaler{}))
	_ = raw.MarshalAndSend(context.Background(), "orders", []byte("plain"))
	msg = sender.snapshot()[2].msgs[0]
	if string(msg.Payload) != "plain" || msg.Header(HeaderContentType) != ContentTypeOctetStream {
		t.Fatalf("raw message = %+v", msg)
	}
}

func TestProducerSendBatch(t *testing.T) {
	sender := &captureSender{}
	p, _ := NewProducer(sender)
	msgs := []*Message{NewMessage([]byte("a")), NewMessage([]byte("b"))}
	if err := p.SendBatch(context.Background(), "orders", msgs); err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	calls := sender.snapshot()
	if len(calls) != 1 || len(calls[0].msgs) != 2 {
		t.Fatalf("batch should be a single send with two messages, got %+v", calls)
	}
	if msgs[0].Header(HeaderID) == msgs[1].Header(HeaderID) {
		t.Fatalf("each message must get its own id")
	}
}

func TestProducerSendMiddleware(t *testing.T) {
	var order []string
	trace := func(next SendFunc) SendFunc {
		return func(ctx context.Context, dest string, msgs ...*Message) error {
			order = append(order, "trace")
			msgs[0].SetHeader("trace", "on")
			return next(ctx, dest, msgs...)
		}
	}
	audit := func(next SendFunc) SendFunc {
		return func(ctx context.Context, dest string, msgs ...*Message) error {
			order = append(order, "audit")
			return next(ctx, dest, msgs...)
		}
	}
	sender := &captureSender{}
	p, _ := NewProducer(sender, WithSendMiddleware(trace, audit))

	if err := p.Send(context.Background(), "orders", NewMessage([]byte("x"))); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if strings.Join(order, ",") != "trace,audit" {
		t.Fatalf("middleware order = %v, want trace,audit", order)
	}
	if got := sender.snapshot()[0].msgs[0].Header("trace"); got != "on" {
		t.Fatalf("middleware changes must reach the sender, got %q", got)
	}
}

func TestProducerMiddlewareCanShortCircuit(t *testing.T) {
	errBlocked := errors.New("blocked")
	sender := &captureSender{}
	p, _ := NewProducer(sender, WithSendMiddleware(func(next SendFunc) SendFunc {
		return func(context.Context, string, ...*Message) error { return errBlocked }
	}))

	err := p.Send(context.Background(), "orders", NewMessage([]byte("x")))
	if !errors.Is(err, errBlocked) {
		t.Fatalf("Send = %v, want %v", err, errBlocked)
	}
	if len(sender.snapshot()) != 0 {
		t.Fatalf("sender must not be called when a middleware short-circuits")
	}
}

func TestProducerValidation(t *testing.T) {
	sender := &captureSender{}
	p, _ := NewProducer(sender)
	ctx := context.Background()

	if err := p.Send(ctx, "", NewMessage(nil)); !errors.Is(err, ErrEmptyDestination) {
		t.Fatalf("empty destination: %v", err)
	}
	if err := p.Send(ctx, "orders", nil); !errors.Is(err, ErrNilMessage) {
		t.Fatalf("nil message: %v", err)
	}
	if err := p.Send(ctx, "orders"); err != nil {
		t.Fatalf("no message: %v", err)
	}
	if len(sender.snapshot()) != 0 {
		t.Fatalf("invalid sends must not reach the sender")
	}
	if err := p.MarshalAndSend(ctx, "orders", make(chan int)); err == nil {
		t.Fatalf("unmarshalable payload should fail")
	}
}

func TestProducerClose(t *testing.T) {
	sender := &captureSender{}
	p, _ := NewProducer(sender)
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !sender.closed {
		t.Fatalf("Close must close the sender")
	}
}

func TestNewProducerNilSender(t *testing.T) {
	if _, err := NewProducer(nil); !errors.Is(err, ErrNilSender) {
		t.Fatalf("NewProducer(nil) = %v", err)
	}
}

// 确保 ID 头的默认生成器满足 UUID 格式（被 JSON 序列化后仍可读）。
func TestDefaultIDGenerator(t *testing.T) {
	sender := &captureSender{}
	p, _ := NewProducer(sender)
	_ = p.Send(context.Background(), "orders", NewMessage([]byte("x")))
	id := sender.snapshot()[0].msgs[0].Header(HeaderID)
	if !regexp.MustCompile(`^[0-9a-f-]{36}$`).MatchString(id) {
		t.Fatalf("id = %q", id)
	}
	data, _ := json.Marshal(sender.snapshot()[0].msgs[0].Headers)
	if !strings.Contains(string(data), HeaderID) {
		t.Fatalf("headers must serialize: %s", data)
	}
}
