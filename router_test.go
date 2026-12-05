package messaging_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/lynxland/messaging-go"
)

type spySender struct {
	name     string
	closeErr error
	mu       sync.Mutex
	sent     []string
	closes   int
}

func (s *spySender) Send(_ context.Context, destination string, _ ...*messaging.Message) error {
	s.mu.Lock()
	s.sent = append(s.sent, destination)
	s.mu.Unlock()
	return nil
}

func (s *spySender) Close() error {
	s.mu.Lock()
	s.closes++
	s.mu.Unlock()
	return s.closeErr
}

func (s *spySender) destinations() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.sent))
	copy(out, s.sent)
	return out
}

func (s *spySender) closeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closes
}

type spyReceiver struct {
	name     string
	closeErr error
	mu       sync.Mutex
	subs     []messaging.Subscription
	closes   int
}

func (r *spyReceiver) Receive(_ context.Context, sub messaging.Subscription, _ messaging.HandlerFunc) error {
	r.mu.Lock()
	r.subs = append(r.subs, sub)
	r.mu.Unlock()
	return nil
}

func (r *spyReceiver) Close() error {
	r.mu.Lock()
	r.closes++
	r.mu.Unlock()
	return r.closeErr
}

func (r *spyReceiver) closeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closes
}

func TestSenderRouterPriorityAndFallback(t *testing.T) {
	def := &spySender{name: "default"}
	exact := &spySender{name: "exact"}
	shortPref := &spySender{name: "short"}
	longPref := &spySender{name: "long"}

	router, err := messaging.NewSenderRouter(messaging.SenderRouterConfig{
		Default: def,
		Routes: map[string]messaging.Sender{
			"metrics.core.cpu": exact,
		},
		Prefixes: map[string]messaging.Sender{
			"metrics.":      shortPref,
			"metrics.core.": longPref,
		},
	})
	if err != nil {
		t.Fatalf("NewSenderRouter: %v", err)
	}

	ctx := context.Background()
	msg := messaging.NewMessage([]byte("x"))
	for _, dest := range []string{"metrics.core.cpu", "metrics.core.mem", "metrics.disk", "orders"} {
		if err := router.Send(ctx, dest, msg); err != nil {
			t.Fatalf("Send(%s): %v", dest, err)
		}
	}

	if got := exact.destinations(); len(got) != 1 || got[0] != "metrics.core.cpu" {
		t.Fatalf("exact got %v", got)
	}
	if got := longPref.destinations(); len(got) != 1 || got[0] != "metrics.core.mem" {
		t.Fatalf("long prefix got %v", got)
	}
	if got := shortPref.destinations(); len(got) != 1 || got[0] != "metrics.disk" {
		t.Fatalf("short prefix got %v", got)
	}
	if got := def.destinations(); len(got) != 1 || got[0] != "orders" {
		t.Fatalf("default got %v", got)
	}
}

func TestSenderRouterNoDefaultReturnsErrNoRoute(t *testing.T) {
	target := &spySender{name: "orders"}
	router, err := messaging.NewSenderRouter(messaging.SenderRouterConfig{
		Routes: map[string]messaging.Sender{"orders": target},
	})
	if err != nil {
		t.Fatalf("NewSenderRouter: %v", err)
	}
	if err := router.Send(context.Background(), "orders", messaging.NewMessage(nil)); err != nil {
		t.Fatalf("Send(orders): %v", err)
	}
	if err := router.Send(context.Background(), "unknown", messaging.NewMessage(nil)); !errors.Is(err, messaging.ErrNoRoute) {
		t.Fatalf("Send(unknown) = %v, want ErrNoRoute", err)
	}
}

func TestSenderRouterCloseDeduplicatesAndIsIdempotent(t *testing.T) {
	errA, errB := errors.New("close a"), errors.New("close b")
	shared := &spySender{name: "shared", closeErr: errA}
	other := &spySender{name: "other", closeErr: errB}

	router, err := messaging.NewSenderRouter(messaging.SenderRouterConfig{
		Default: shared,
		Routes: map[string]messaging.Sender{
			"a": shared,
			"b": other,
		},
		Prefixes: map[string]messaging.Sender{
			"p.": shared,
		},
	})
	if err != nil {
		t.Fatalf("NewSenderRouter: %v", err)
	}
	closeErr := router.Close()
	if !errors.Is(closeErr, errA) || !errors.Is(closeErr, errB) {
		t.Fatalf("Close = %v, want both errA and errB", closeErr)
	}
	if err := router.Close(); !errors.Is(err, errA) {
		t.Fatalf("second Close = %v, want same cached error", err)
	}
	if shared.closeCount() != 1 || other.closeCount() != 1 {
		t.Fatalf("close counts: shared=%d other=%d, want 1 each", shared.closeCount(), other.closeCount())
	}
}

func TestSenderRouterValidation(t *testing.T) {
	valid := &spySender{}
	cases := []struct {
		name string
		cfg  messaging.SenderRouterConfig
	}{
		{"empty", messaging.SenderRouterConfig{}},
		{"empty route key", messaging.SenderRouterConfig{Routes: map[string]messaging.Sender{"": valid}}},
		{"nil route sender", messaging.SenderRouterConfig{Routes: map[string]messaging.Sender{"a": nil}}},
		{"empty prefix key", messaging.SenderRouterConfig{Prefixes: map[string]messaging.Sender{"": valid}}},
		{"nil prefix sender", messaging.SenderRouterConfig{Prefixes: map[string]messaging.Sender{"a.": nil}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := messaging.NewSenderRouter(tc.cfg); err == nil {
				t.Fatalf("expected error")
			}
		})
	}
}

func TestReceiverRouterPriorityAndFallback(t *testing.T) {
	def := &spyReceiver{name: "default"}
	exact := &spyReceiver{name: "exact"}
	group := &spyReceiver{name: "group"}
	shortPref := &spyReceiver{name: "short"}
	longPref := &spyReceiver{name: "long"}

	router, err := messaging.NewReceiverRouter(messaging.ReceiverRouterConfig{
		Default: def,
		Routes: map[string]messaging.Receiver{
			"orders": exact,
		},
		Groups: map[messaging.RouteGroup]messaging.Receiver{
			{Destination: "orders", Group: "audit"}: group,
		},
		Prefixes: map[string]messaging.Receiver{
			"metrics.":      shortPref,
			"metrics.core.": longPref,
		},
	})
	if err != nil {
		t.Fatalf("NewReceiverRouter: %v", err)
	}

	ctx := context.Background()
	nop := func(context.Context, *messaging.Message) error { return nil }
	_ = router.Receive(ctx, messaging.Subscription{Destination: "orders", Group: "audit"}, nop)
	_ = router.Receive(ctx, messaging.Subscription{Destination: "orders", Group: "billing"}, nop)
	_ = router.Receive(ctx, messaging.Subscription{Destination: "metrics.core.cpu", Group: "g"}, nop)
	_ = router.Receive(ctx, messaging.Subscription{Destination: "metrics.disk", Group: "g"}, nop)
	_ = router.Receive(ctx, messaging.Subscription{Destination: "other", Group: "g"}, nop)

	if len(group.subs) != 1 || group.subs[0].Group != "audit" {
		t.Fatalf("group receiver got %+v", group.subs)
	}
	if len(exact.subs) != 1 || exact.subs[0].Group != "billing" {
		t.Fatalf("exact receiver got %+v", exact.subs)
	}
	if len(longPref.subs) != 1 || longPref.subs[0].Destination != "metrics.core.cpu" {
		t.Fatalf("long prefix got %+v", longPref.subs)
	}
	if len(shortPref.subs) != 1 || shortPref.subs[0].Destination != "metrics.disk" {
		t.Fatalf("short prefix got %+v", shortPref.subs)
	}
	if len(def.subs) != 1 || def.subs[0].Destination != "other" {
		t.Fatalf("default got %+v", def.subs)
	}
}

func TestReceiverRouterNoDefaultAndClose(t *testing.T) {
	shared := &spyReceiver{}
	router, err := messaging.NewReceiverRouter(messaging.ReceiverRouterConfig{
		Routes:   map[string]messaging.Receiver{"orders": shared},
		Prefixes: map[string]messaging.Receiver{"o": shared},
	})
	if err != nil {
		t.Fatalf("NewReceiverRouter: %v", err)
	}
	nop := func(context.Context, *messaging.Message) error { return nil }
	if err := router.Receive(context.Background(), messaging.Subscription{Destination: "unknown"}, nop); !errors.Is(err, messaging.ErrNoRoute) {
		t.Fatalf("Receive(unknown) = %v, want ErrNoRoute", err)
	}
	if err := router.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := router.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if shared.closeCount() != 1 {
		t.Fatalf("closeCount = %d, want 1", shared.closeCount())
	}
}

func TestReceiverRouterValidation(t *testing.T) {
	valid := &spyReceiver{}
	cases := []struct {
		name string
		cfg  messaging.ReceiverRouterConfig
	}{
		{"empty", messaging.ReceiverRouterConfig{}},
		{"empty route key", messaging.ReceiverRouterConfig{Routes: map[string]messaging.Receiver{"": valid}}},
		{"nil route receiver", messaging.ReceiverRouterConfig{Routes: map[string]messaging.Receiver{"a": nil}}},
		{"empty group dest", messaging.ReceiverRouterConfig{Groups: map[messaging.RouteGroup]messaging.Receiver{{Group: "g"}: valid}}},
		{"empty group name", messaging.ReceiverRouterConfig{Groups: map[messaging.RouteGroup]messaging.Receiver{{Destination: "d"}: valid}}},
		{"nil group receiver", messaging.ReceiverRouterConfig{Groups: map[messaging.RouteGroup]messaging.Receiver{{Destination: "d", Group: "g"}: nil}}},
		{"empty prefix", messaging.ReceiverRouterConfig{Prefixes: map[string]messaging.Receiver{"": valid}}},
		{"nil prefix receiver", messaging.ReceiverRouterConfig{Prefixes: map[string]messaging.Receiver{"a.": nil}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := messaging.NewReceiverRouter(tc.cfg); err == nil {
				t.Fatalf("expected error")
			}
		})
	}
}
