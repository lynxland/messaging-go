package messaging

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

var errBoom = errors.New("boom")

// slogNew 返回输出到 w 的 Debug 级别 logger。
func slogNew(w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// slogNewDiscard 返回默认级别（Info）、丢弃输出的 logger。
func slogNewDiscard() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func runHandler(h HandlerFunc, msg *Message) error {
	return h(context.Background(), msg)
}

func TestRecoverConvertsPanic(t *testing.T) {
	h := Recover()(func(context.Context, *Message) error {
		panic("kaboom")
	})
	err := runHandler(h, NewMessage(nil))
	if err == nil || !strings.Contains(err.Error(), "kaboom") || !strings.Contains(err.Error(), "panic in message handler") {
		t.Fatalf("Recover should turn the panic into an error, got %v", err)
	}

	// 没有 Recover 时 panic 正常向上传播。
	func() {
		defer func() {
			if recover() == nil {
				t.Fatalf("expected the panic to propagate without Recover")
			}
		}()
		_ = runHandler(func(context.Context, *Message) error { panic("x") }, NewMessage(nil))
	}()
}

func TestRetry(t *testing.T) {
	t.Run("succeeds after transient failures", func(t *testing.T) {
		var calls int
		h := Retry(3, 0)(func(context.Context, *Message) error {
			calls++
			if calls < 3 {
				return errBoom
			}
			return nil
		})
		if err := runHandler(h, NewMessage(nil)); err != nil {
			t.Fatalf("handler = %v", err)
		}
		if calls != 3 {
			t.Fatalf("calls = %d, want 3", calls)
		}
	})

	t.Run("returns last error when attempts are exhausted", func(t *testing.T) {
		var calls int
		h := Retry(2, 0)(func(context.Context, *Message) error {
			calls++
			return errBoom
		})
		if err := runHandler(h, NewMessage(nil)); !errors.Is(err, errBoom) {
			t.Fatalf("handler = %v, want %v", err, errBoom)
		}
		if calls != 2 {
			t.Fatalf("calls = %d, want 2", calls)
		}
	})

	t.Run("single attempt by default", func(t *testing.T) {
		var calls int
		h := Retry(0, 0)(func(context.Context, *Message) error {
			calls++
			return errBoom
		})
		_ = runHandler(h, NewMessage(nil))
		if calls != 1 {
			t.Fatalf("calls = %d, want 1", calls)
		}
	})

	t.Run("waits between attempts", func(t *testing.T) {
		var calls int
		h := Retry(3, 30*time.Millisecond)(func(context.Context, *Message) error {
			calls++
			return errBoom
		})
		start := time.Now()
		_ = runHandler(h, NewMessage(nil))
		if elapsed := time.Since(start); elapsed < 60*time.Millisecond {
			t.Fatalf("two retries should wait at least 60ms, took %v", elapsed)
		}
	})

	t.Run("cancelled context aborts retries", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var calls int
		h := Retry(10, time.Hour)(func(context.Context, *Message) error {
			calls++
			return errBoom
		})
		start := time.Now()
		err := h(ctx, NewMessage(nil))
		if !errors.Is(err, context.Canceled) || !errors.Is(err, errBoom) {
			t.Fatalf("handler = %v, want both the failure and the cancellation", err)
		}
		if calls != 1 || time.Since(start) > time.Second {
			t.Fatalf("calls = %d, the retry loop must abort immediately", calls)
		}
	})
}

func TestLoggingPassesResultThrough(t *testing.T) {
	var buf strings.Builder
	log := slogNew(&buf)

	ok := Logging(log)(func(context.Context, *Message) error { return nil })
	if err := runHandler(ok, NewMessage([]byte("x"), WithKey("k"), WithHeader(HeaderID, "id-1"))); err != nil {
		t.Fatalf("handler = %v", err)
	}
	if !strings.Contains(buf.String(), "handling message") || !strings.Contains(buf.String(), "message handled") ||
		!strings.Contains(buf.String(), "destination=") {
		t.Fatalf("unexpected log output: %s", buf.String())
	}

	buf.Reset()
	failing := Logging(log)(func(context.Context, *Message) error { return errBoom })
	if err := runHandler(failing, NewMessage(nil)); !errors.Is(err, errBoom) {
		t.Fatalf("handler = %v", err)
	}
	if !strings.Contains(buf.String(), "message handler failed") {
		t.Fatalf("failures must be logged: %s", buf.String())
	}

	buf.Reset()
	quiet := Logging(slogNewDiscard())(func(context.Context, *Message) error { return nil })
	if err := runHandler(quiet, NewMessage(nil)); err != nil || buf.Len() != 0 {
		t.Fatalf("a logger above debug level must not log, err=%v out=%q", err, buf.String())
	}
}
