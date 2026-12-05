package franz

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	kgo "github.com/twmb/franz-go/pkg/kgo"

	"github.com/lynxland/messaging-go"
)

func TestNewRequiresBrokers(t *testing.T) {
	if _, err := NewSender(SenderConfig{}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("NewSender empty = %v, want ErrNoBrokers", err)
	}
	if _, err := NewReceiver(ReceiverConfig{}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("NewReceiver empty = %v, want ErrNoBrokers", err)
	}
	if _, err := NewSender(SenderConfig{
		Topics: map[string]ProducerConfig{"order": {Topic: "topic_order"}},
	}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("NewSender topic without conn = %v, want ErrNoBrokers", err)
	}
}

func TestAuth(t *testing.T) {
	if name := PlainAuth("user", "pass").Name(); name != "PLAIN" {
		t.Fatalf("plain mechanism = %q", name)
	}
	for _, tc := range []struct {
		algo SCRAMAlgorithm
		name string
	}{{SCRAMSHA256, "SCRAM-SHA-256"}, {SCRAMSHA512, "SCRAM-SHA-512"}} {
		m, err := SCRAMAuth("user", "pass", tc.algo)
		if err != nil {
			t.Fatalf("SCRAMAuth: %v", err)
		}
		if name := m.Name(); name != tc.name {
			t.Fatalf("algorithm %d: mechanism = %q, want %q", tc.algo, name, tc.name)
		}
	}
	if _, err := SCRAMAuth("user", "pass", SCRAMAlgorithm(99)); err == nil || !strings.Contains(err.Error(), "SCRAM auth") {
		t.Fatalf("unknown SCRAM algorithm should fail, got %v", err)
	}
}

func TestConfigDefaultsAndClientDeduplication(t *testing.T) {
	if got := acksToKgo(RequireOne); got != kgo.LeaderAck() {
		t.Fatalf("RequireOne -> %v", got)
	}
	if got := acksToKgo(RequireNone); got != kgo.NoAck() {
		t.Fatalf("RequireNone -> %v", got)
	}
	for _, tc := range []struct {
		in   Compression
		want kgo.CompressionCodec
	}{{NoCompression, kgo.NoCompression()}, {Gzip, kgo.GzipCompression()}, {Snappy, kgo.SnappyCompression()},
		{Lz4, kgo.Lz4Compression()}, {Zstd, kgo.ZstdCompression()}} {
		if got := compressionToKgo(tc.in); got != tc.want {
			t.Fatalf("compression %v -> %d, want %d", tc.in, got, tc.want)
		}
	}

	mainConn := ConnConfig{
		Brokers:     []string{"127.0.0.1:1"},
		TLS:         &tls.Config{ServerName: "kafka.internal"},
		ClientID:    "svc",
		DialTimeout: time.Second,
	}
	sender, err := NewSender(SenderConfig{
		Conn: mainConn,
		Default: ProducerConfig{
			BatchTimeout: 50 * time.Millisecond,
			Compression:  Zstd,
		},
		Topics: map[string]ProducerConfig{
			// 仅改物理名：应复用 defaultClient
			"user": {Topic: "topic_user"},
			// 覆写回 NoLinger 与 NoCompression：独立客户端
			"order": {Topic: "topic_order", BatchTimeout: NoLinger, Compression: NoCompression},
			// 两个相同配置指向另一个集群（不同 Conn 指针）：应共享同一个 kgo.Client
			"metrics": {
				Conn:         &ConnConfig{Brokers: []string{"127.0.0.1:2"}},
				Topic:        "bi_metrics",
				BatchBytes:   4 << 20,
				BatchTimeout: 100 * time.Millisecond,
				Acks:         RequireOne,
			},
			"logs": {
				Conn:         &ConnConfig{Brokers: []string{"127.0.0.1:2"}},
				Topic:        "bi_logs",
				BatchBytes:   4 << 20,
				BatchTimeout: 100 * time.Millisecond,
				Acks:         RequireOne,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	if sender.routes["user"].client != sender.defaultClient {
		t.Fatalf("user should reuse defaultClient")
	}
	if sender.routes["order"].client == sender.defaultClient {
		t.Fatalf("order should have its own client")
	}
	if sender.routes["metrics"].client != sender.routes["logs"].client {
		t.Fatalf("identical configs on same cluster should share kgo.Client")
	}
	if len(sender.clients) != 3 {
		t.Fatalf("unique clients = %d, want 3", len(sender.clients))
	}
}

func TestNoDefaultConnMode(t *testing.T) {
	sender, err := NewSender(SenderConfig{
		Topics: map[string]ProducerConfig{
			"task_events": {
				Conn:  &ConnConfig{Brokers: []string{"127.0.0.1:1"}},
				Topic: "topic_task_events",
			},
			"bill": {
				Conn:  &ConnConfig{Brokers: []string{"127.0.0.1:1"}},
				Topic: "bill",
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	if sender.defaultClient != nil {
		t.Fatalf("expected nil defaultClient")
	}
	if len(sender.clients) != 1 {
		t.Fatalf("unique clients = %d, want 1", len(sender.clients))
	}
	if err := sender.Send(context.Background(), "unregistered", messaging.NewMessage([]byte("x"))); !errors.Is(err, ErrUnknownTopic) {
		t.Fatalf("Send unknown = %v, want ErrUnknownTopic", err)
	}

	receiver, err := NewReceiver(ReceiverConfig{
		Topics: map[string]ConsumerConfig{
			"bill": {
				Conn:           &ConnConfig{Brokers: []string{"127.0.0.1:1"}},
				Topic:          "bill_phys",
				Group:          "bill_group",
				CommitInterval: time.Second,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	if err := receiver.Receive(context.Background(), messaging.Subscription{Destination: "unknown", Group: "g"},
		func(context.Context, *messaging.Message) error { return nil }); !errors.Is(err, ErrUnknownTopic) {
		t.Fatalf("Receive unknown = %v, want ErrUnknownTopic", err)
	}
	cfg, phys, err := receiver.resolveSubscription("bill")
	if err != nil {
		t.Fatalf("resolveSubscription: %v", err)
	}
	if phys != "bill_phys" || cfg.commitInterval != time.Second || cfg.resolveGroup("") != "bill_group" {
		t.Fatalf("resolved = phys=%q interval=%v group=%q", phys, cfg.commitInterval, cfg.resolveGroup(""))
	}
}

func TestConsumerOverridesAndGroupPriority(t *testing.T) {
	receiver, err := NewReceiver(ReceiverConfig{
		Conn: ConnConfig{Brokers: []string{"127.0.0.1:1"}},
		Default: ConsumerConfig{
			Group:          "default-group",
			StartOffset:    StartAtEarliest,
			CommitInterval: time.Second,
			MaxWait:        500 * time.Millisecond,
		},
		Topics: map[string]ConsumerConfig{
			"order": {
				Topic:          "topic_order_dev",
				Group:          "order-group",
				StartOffset:    StartAtLatest,
				CommitInterval: CommitImmediate,
				MaxWait:        100 * time.Millisecond,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}

	orderCfg, phys, err := receiver.resolveSubscription("order")
	if err != nil {
		t.Fatalf("resolveSubscription: %v", err)
	}
	if phys != "topic_order_dev" || orderCfg.resolveGroup("sub-group") != "order-group" ||
		orderCfg.commitInterval != 0 || orderCfg.startOffset != StartAtLatest || orderCfg.maxWait != 100*time.Millisecond {
		t.Fatalf("unexpected resolved order config: %+v", orderCfg)
	}

	defCfg, defPhys, err := receiver.resolveSubscription("other")
	if err != nil {
		t.Fatalf("resolveSubscription(other): %v", err)
	}
	if defPhys != "other" || defCfg.resolveGroup("sub-group") != "sub-group" || defCfg.resolveGroup("") != "default-group" {
		t.Fatalf("unexpected default resolution: phys=%q", defPhys)
	}
}

// closeHook 记录客户端关闭事件，用来证明 ClientOptions 确实传到了底层客户端。
type closeHook struct {
	mu     sync.Mutex
	closed int
}

func (h *closeHook) OnClientClosed(*kgo.Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed++
}

func TestClientOptionsReachesTheClient(t *testing.T) {
	hook := &closeHook{}
	sender, err := NewSender(SenderConfig{
		Conn:    ConnConfig{Brokers: []string{"127.0.0.1:1"}},
		Default: ProducerConfig{ClientOptions: []kgo.Opt{kgo.WithHooks(hook)}},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	sender.Close()
	sender.Close() // 幂等
	hook.mu.Lock()
	defer hook.mu.Unlock()
	if hook.closed != 1 {
		t.Fatalf("client close hook called %d times, want 1", hook.closed)
	}
}

func TestMessageMapping(t *testing.T) {
	out := toKgoRecord("topic_orders_dev", &messaging.Message{
		Key:     "k-1",
		Payload: []byte("body"),
		Headers: messaging.Headers{"a": "1", "b": "2"},
	})
	if out.Topic != "topic_orders_dev" || string(out.Key) != "k-1" || string(out.Value) != "body" || len(out.Headers) != 2 {
		t.Fatalf("toKgoRecord = %+v", out)
	}
	if keyless := toKgoRecord("orders", messaging.NewMessage(nil)); keyless.Key != nil {
		t.Fatalf("an empty key must map to a nil key, got %q", keyless.Key)
	}

	now := time.Now()
	in := fromKgoRecord("orders", &kgo.Record{
		Topic:       "topic_orders_dev",
		Partition:   3,
		Offset:      42,
		LeaderEpoch: 5,
		Key:         []byte("k-1"),
		Value:       []byte("body"),
		Timestamp:   now,
		Headers:     []kgo.RecordHeader{{Key: "a", Value: []byte("1")}},
	})
	if in.Key != "k-1" || string(in.Payload) != "body" || in.Destination != "orders" || in.Header("a") != "1" {
		t.Fatalf("fromKgoRecord = %+v", in)
	}
	if phys, ok := Topic(in); !ok || phys != "topic_orders_dev" {
		t.Fatalf("Topic = %q, %v", phys, ok)
	}
	if partition, ok := Partition(in); !ok || partition != 3 {
		t.Fatalf("Partition = %d, %v", partition, ok)
	}
	if offset, ok := Offset(in); !ok || offset != 42 {
		t.Fatalf("Offset = %d, %v", offset, ok)
	}
	if ts, ok := Timestamp(in); !ok || !ts.Equal(now) {
		t.Fatalf("Timestamp = %v, %v", ts, ok)
	}
	if _, ok := Partition(messaging.NewMessage(nil)); ok {
		t.Fatalf("messages without metadata must report false")
	}

	rec := toRecord("topic_orders_dev", "orders", &kgo.Record{Topic: "topic_orders_dev", Partition: 3, Offset: 42, LeaderEpoch: 5, Value: []byte("x")})
	if rec.Topic != "topic_orders_dev" || rec.Message.Destination != "orders" || rec.Partition != 3 || rec.Offset != 42 || rec.Epoch != 5 {
		t.Fatalf("toRecord = %+v", rec)
	}
}

func TestSenderValidationAndClose(t *testing.T) {
	sender, err := NewSender(SenderConfig{Conn: ConnConfig{Brokers: []string{"127.0.0.1:1"}}})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	ctx := context.Background()
	if err := sender.Send(ctx, "orders"); err != nil {
		t.Fatalf("Send without messages = %v", err)
	}
	if err := sender.Send(ctx, "orders", nil); !errors.Is(err, messaging.ErrNilMessage) {
		t.Fatalf("Send with a nil message = %v", err)
	}
	sender.Close()
	if err := sender.Send(ctx, "orders", messaging.NewMessage(nil)); err == nil {
		t.Fatalf("Send after Close must fail")
	}
}

func TestSenderReportsDeliveryFailure(t *testing.T) {
	sender, err := NewSender(SenderConfig{
		Conn: ConnConfig{Brokers: []string{"127.0.0.1:1"}, DialTimeout: 200 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	err = sender.Send(ctx, "orders", messaging.NewMessage([]byte("x")))
	if err == nil || !strings.Contains(err.Error(), `messaging/franz: write 1 message(s) to topic "orders"`) {
		t.Fatalf("Send to an unreachable broker = %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("Send should give up around the context deadline, took %v", time.Since(start))
	}
}

func TestReceiverRequiresGroup(t *testing.T) {
	receiver, err := NewReceiver(ReceiverConfig{Conn: ConnConfig{Brokers: []string{"127.0.0.1:1"}}})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	err = receiver.Receive(context.Background(), messaging.Subscription{Destination: "orders"},
		func(context.Context, *messaging.Message) error { return nil })
	if !errors.Is(err, ErrGroupRequired) || !strings.Contains(err.Error(), "orders") {
		t.Fatalf("Receive without a group = %v", err)
	}
}

func TestReceiverKeepsRetryingWhenBrokerIsDown(t *testing.T) {
	var buf lockedBuffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	receiver, err := NewReceiver(ReceiverConfig{
		Conn: ConnConfig{Brokers: []string{"127.0.0.1:1"}, DialTimeout: 200 * time.Millisecond, Logger: logger},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	err = receiver.Receive(ctx, messaging.Subscription{Destination: "orders", Group: "g"},
		func(context.Context, *messaging.Message) error { return nil })
	if err != nil {
		t.Fatalf("Receive = %v, want nil after cancel", err)
	}
	if !strings.Contains(buf.String(), "127.0.0.1:1") {
		t.Fatalf("expected connection attempts to be logged, got %q", buf.String())
	}
}

func TestIdempotentWriteRequiresAllAcks(t *testing.T) {
	if _, err := NewSender(SenderConfig{
		Conn:    ConnConfig{Brokers: []string{"a:9092"}},
		Default: ProducerConfig{IdempotentWrite: true, Acks: RequireOne},
	}); err == nil || !strings.Contains(err.Error(), "requires Acks=RequireAll") {
		t.Fatalf("idempotent write with acks=1 = %v, want a config error", err)
	}
	sender, err := NewSender(SenderConfig{
		Conn:    ConnConfig{Brokers: []string{"127.0.0.1:1"}},
		Default: ProducerConfig{Acks: RequireNone},
	})
	if err != nil {
		t.Fatalf("NewSender with acks=0 = %v", err)
	}
	sender.Close()
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestKgoLoggerBridge(t *testing.T) {
	var buf bytes.Buffer
	verbose := kgoLogger{slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	if verbose.Level() != kgo.LogLevelDebug {
		t.Fatalf("Level = %v", verbose.Level())
	}
	verbose.Log(kgo.LogLevelWarn, "request failed", "broker", 1)
	if !strings.Contains(buf.String(), "request failed") || !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "broker=1") {
		t.Fatalf("unexpected log output %q", buf.String())
	}
	buf.Reset()
	verbose.Log(kgo.LogLevelInfo, "chatty")
	if !strings.Contains(buf.String(), "level=DEBUG") {
		t.Fatalf("info logs must be lowered to debug, got %q", buf.String())
	}

	buf.Reset()
	quiet := kgoLogger{slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))}
	quiet.Log(kgo.LogLevelInfo, "noise")
	quiet.Log(kgo.LogLevelNone, "nothing")
	if buf.Len() != 0 {
		t.Fatalf("logs below the level must be dropped, got %q", buf.String())
	}
}

func TestWriteErrorIncludesTopicAndUnknownTopicHint(t *testing.T) {
	err := wrapWriteError("messaging-go-demo", "messaging-go-demo", "127.0.0.1:9092", 1, kerr.UnknownTopicOrPartition)
	if !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatalf("wrapped error must preserve UnknownTopicOrPartition: %v", err)
	}
	want := `messaging/franz: topic "messaging-go-demo" does not exist on broker 127.0.0.1:9092 (write 1 message(s)):`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("got %q, want substring %q", err.Error(), want)
	}

	mapped := wrapWriteError("prod.orders", "orders", "bi:9092", 2, errors.Join(kerr.UnknownTopicOrPartition))
	wantMapped := `messaging/franz: topic "prod.orders" (destination "orders") does not exist on broker bi:9092 (write 2 message(s)):`
	if !strings.Contains(mapped.Error(), wantMapped) {
		t.Fatalf("got %q, want substring %q", mapped.Error(), wantMapped)
	}

	other := wrapWriteError("prod.orders", "orders", "bi:9092", 1, errors.New("dial timeout"))
	if !strings.Contains(other.Error(), `messaging/franz: write 1 message(s) to topic "prod.orders" (destination "orders"): dial timeout`) {
		t.Fatalf("unexpected generic error: %q", other.Error())
	}
}

func TestConsumerLoggerIncludesTopicAndGroup(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	l := consumerLogger(base, "prod.orders", "orders", "billing")
	l.Warn("kafka: fetch error", "partition", 0, "error", kerr.UnknownTopicOrPartition)
	out := buf.String()
	for _, sub := range []string{"topic=prod.orders", "group=billing", "destination=orders"} {
		if !strings.Contains(out, sub) {
			t.Fatalf("log %q missing %q", out, sub)
		}
	}

	buf.Reset()
	consumerLogger(base, "orders", "orders", "billing").Warn("msg")
	if strings.Contains(buf.String(), "destination=") {
		t.Fatalf("unexpected duplicate destination attr in %q", buf.String())
	}
}
