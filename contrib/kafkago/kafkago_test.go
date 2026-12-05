package kafkago

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/lynxland/messaging-go"
)

func TestNewRequiresBrokers(t *testing.T) {
	if _, err := NewSender(SenderConfig{}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("NewSender empty = %v, want ErrNoBrokers", err)
	}
	if _, err := NewReceiver(ReceiverConfig{}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("NewReceiver empty = %v, want ErrNoBrokers", err)
	}
	// 无全局 Conn 时，Topics 条目未填 Conn 也必须报错。
	if _, err := NewSender(SenderConfig{
		Topics: map[string]ProducerConfig{"order": {Topic: "topic_order"}},
	}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("NewSender topic without conn = %v, want ErrNoBrokers", err)
	}
	if _, err := NewReceiver(ReceiverConfig{
		Topics: map[string]ConsumerConfig{"order": {Topic: "topic_order"}},
	}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("NewReceiver topic without conn = %v, want ErrNoBrokers", err)
	}
}

func TestDefaults(t *testing.T) {
	sender, err := NewSender(SenderConfig{
		Conn: ConnConfig{Brokers: []string{"a:9092", "b:9092"}},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	w := sender.defaultWriter
	if _, ok := w.Balancer.(*kafka.Murmur2Balancer); !ok {
		t.Fatalf("default balancer = %T, want Murmur2", w.Balancer)
	}
	if w.RequiredAcks != kafka.RequireAll || w.Compression != kafka.Compression(0) {
		t.Fatalf("writer acks/compression = %v/%v, want RequireAll/none", w.RequiredAcks, w.Compression)
	}
	if w.BatchSize != defaultBatchSize || w.BatchBytes != defaultBatchBytes || w.BatchTimeout != defaultBatchTimeout {
		t.Fatalf("writer batch defaults = %d/%d/%v", w.BatchSize, w.BatchBytes, w.BatchTimeout)
	}
	if w.Topic != "" {
		t.Fatalf("writer must not pin a topic, got %q", w.Topic)
	}
	if got := w.Addr.String(); got != "a:9092,b:9092" {
		t.Fatalf("addr = %q", got)
	}

	receiver, err := NewReceiver(ReceiverConfig{
		Conn: ConnConfig{Brokers: []string{"a:9092", "b:9092"}},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	cfg, physical, err := receiver.resolveSubscription("orders")
	if err != nil {
		t.Fatalf("resolveSubscription: %v", err)
	}
	rc := cfg.readerConfig(physical, cfg.resolveGroup("billing"), nil)
	if rc.Topic != "orders" || rc.GroupID != "billing" || len(rc.Brokers) != 2 {
		t.Fatalf("reader config = %+v", rc)
	}
	if rc.StartOffset != kafka.LastOffset {
		t.Fatalf("default start offset = %d, want LastOffset", rc.StartOffset)
	}
	if rc.CommitInterval != 0 || cfg.commitInterval != 0 {
		t.Fatalf("default commit interval = %v/%v, want 0", rc.CommitInterval, cfg.commitInterval)
	}
	if rc.MinBytes != defaultMinBytes || rc.MaxBytes != defaultMaxBytes || rc.MaxWait != defaultMaxWait {
		t.Fatalf("reader fetch defaults = %d/%d/%v", rc.MinBytes, rc.MaxBytes, rc.MaxWait)
	}
	if !rc.WatchPartitionChanges {
		t.Fatalf("WatchPartitionChanges should default to true")
	}
	if rc.Dialer == nil || rc.Dialer == kafka.DefaultDialer {
		t.Fatalf("reader must use its own dialer, not the global DefaultDialer")
	}
	if rc.Dialer.Timeout != defaultDialTimeout {
		t.Fatalf("dial timeout = %v", rc.Dialer.Timeout)
	}
}

func TestTopicOverridesAndDeduplication(t *testing.T) {
	mainConn := ConnConfig{Brokers: []string{"main:9092"}}
	biConn := ConnConfig{Brokers: []string{"bi:9092"}}

	sender, err := NewSender(SenderConfig{
		Conn: mainConn,
		Default: ProducerConfig{
			BatchSize:    100,
			BatchTimeout: 5 * time.Millisecond,
			Compression:  Snappy,
		},
		Topics: map[string]ProducerConfig{
			// 覆盖全部项，并把 Compression 显式覆写回 NoCompression
			"order": {
				Topic:        "topic_order_dev",
				BatchSize:    1,
				BatchTimeout: time.Millisecond,
				Compression:  NoCompression,
			},
			// 仅改物理名：应复用 defaultWriter
			"user": {
				Topic: "topic_user_dev",
			},
			// 两个同集群、同配置的 topic（即使传不同 Conn 指针）应共享同一个 Writer 和 Transport
			"metrics": {
				Conn:         &biConn,
				Topic:        "bi_metrics_dev",
				BatchSize:    1000,
				BatchTimeout: 100 * time.Millisecond,
				Acks:         RequireOne,
			},
			"logs": {
				Conn:         &ConnConfig{Brokers: []string{"bi:9092"}},
				Topic:        "bi_logs_dev",
				BatchSize:    1000,
				BatchTimeout: 100 * time.Millisecond,
				Acks:         RequireOne,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	// user 应直接复用 defaultWriter。
	if sender.routes["user"].writer != sender.defaultWriter || sender.routes["user"].physicalTopic != "topic_user_dev" {
		t.Fatalf("user should reuse defaultWriter with physical topic")
	}
	// order 应与 defaultWriter 共享同一个 Transport，但拥有独立 Writer。
	orderW := sender.routes["order"].writer
	if orderW == sender.defaultWriter {
		t.Fatalf("order must have its own writer")
	}
	if orderW.Transport != sender.defaultWriter.Transport {
		t.Fatalf("same-cluster writers should share Transport")
	}
	if orderW.BatchSize != 1 || orderW.BatchTimeout != time.Millisecond || orderW.Compression != kafka.Compression(0) {
		t.Fatalf("order writer config = %+v", orderW)
	}
	// metrics 和 logs 指向同一 BI 集群且配置完全相同：共享同一个 Writer，且只有 3 个唯一 Writer（default / order / bi）。
	metricsW, logsW := sender.routes["metrics"].writer, sender.routes["logs"].writer
	if metricsW != logsW {
		t.Fatalf("identical topic configs on the same cluster should share a writer")
	}
	if metricsW.Transport == sender.defaultWriter.Transport {
		t.Fatalf("different clusters must not share Transport")
	}
	if metricsW.BatchSize != 1000 || metricsW.BatchTimeout != 100*time.Millisecond || metricsW.RequiredAcks != kafka.RequireOne {
		t.Fatalf("metrics writer config = %+v", metricsW)
	}
	if len(sender.writers) != 3 {
		t.Fatalf("unique writers = %d, want 3", len(sender.writers))
	}
}

func TestNoDefaultConnMode(t *testing.T) {
	// 无全局 Conn 与 Default：仅由 Topics 显式配置（典型 YAML 场景）。
	sender, err := NewSender(SenderConfig{
		Topics: map[string]ProducerConfig{
			"task_events": {
				Conn:  &ConnConfig{Brokers: []string{"127.0.0.1:9092"}},
				Topic: "topic_task_events",
			},
			"bill": {
				Conn:  &ConnConfig{Brokers: []string{"127.0.0.1:9092"}},
				Topic: "bill",
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	if sender.defaultWriter != nil {
		t.Fatalf("expected nil defaultWriter when top-level Conn is empty")
	}
	// 相同 brokers 的两个 topic 应自动复用 1 个 Writer。
	if len(sender.writers) != 1 {
		t.Fatalf("unique writers = %d, want 1", len(sender.writers))
	}
	if err := sender.Send(context.Background(), "unregistered", messaging.NewMessage([]byte("x"))); !errors.Is(err, ErrUnknownTopic) {
		t.Fatalf("Send unknown = %v, want ErrUnknownTopic", err)
	}

	receiver, err := NewReceiver(ReceiverConfig{
		Topics: map[string]ConsumerConfig{
			"bill": {
				Conn:           &ConnConfig{Brokers: []string{"127.0.0.1:9092"}},
				Topic:          "bill_phys",
				Group:          "bill_group",
				CommitInterval: time.Second,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	err = receiver.Receive(context.Background(), messaging.Subscription{Destination: "unregistered", Group: "g"},
		func(context.Context, *messaging.Message) error { return nil })
	if !errors.Is(err, ErrUnknownTopic) {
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
	biConn := ConnConfig{Brokers: []string{"bi:9092"}}
	receiver, err := NewReceiver(ReceiverConfig{
		Conn: ConnConfig{Brokers: []string{"main:9092"}},
		Default: ConsumerConfig{
			Group:          "default-group",
			StartOffset:    StartAtEarliest,
			CommitInterval: 2 * time.Second,
			MaxWait:        500 * time.Millisecond,
		},
		Topics: map[string]ConsumerConfig{
			"order": {
				Topic:                        "topic_order_dev",
				Group:                        "order-explicit-group",
				StartOffset:                  StartAtLatest,
				CommitInterval:               CommitImmediate,
				MaxWait:                      100 * time.Millisecond,
				DisableWatchPartitionChanges: true,
			},
			"metrics": {
				Conn:  &biConn,
				Topic: "bi_metrics",
			},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}

	// order：显式 Group 优先于 Subscribe WithGroup；CommitImmediate 覆写回 0；StartAtLatest 覆写回 LastOffset。
	orderCfg, orderPhys, err := receiver.resolveSubscription("order")
	if err != nil {
		t.Fatalf("resolveSubscription(order): %v", err)
	}
	if orderPhys != "topic_order_dev" {
		t.Fatalf("physical = %q", orderPhys)
	}
	if got := orderCfg.resolveGroup("sub-group"); got != "order-explicit-group" {
		t.Fatalf("group = %q, want order-explicit-group", got)
	}
	if orderCfg.commitInterval != 0 {
		t.Fatalf("commitInterval = %v, want 0", orderCfg.commitInterval)
	}
	rc := orderCfg.readerConfig(orderPhys, orderCfg.resolveGroup("sub-group"), nil)
	if rc.StartOffset != kafka.LastOffset || rc.MaxWait != 100*time.Millisecond || rc.WatchPartitionChanges {
		t.Fatalf("order readerConfig = %+v", rc)
	}

	// metrics：未设 Group 时，Subscribe WithGroup 优先于 Default.Group；未设 Subscribe Group 时回落 Default.Group。
	metricsCfg, metricsPhys, err := receiver.resolveSubscription("metrics")
	if err != nil {
		t.Fatalf("resolveSubscription(metrics): %v", err)
	}
	if metricsPhys != "bi_metrics" || metricsCfg.conn.brokers[0] != "bi:9092" {
		t.Fatalf("metrics = %q %v", metricsPhys, metricsCfg.conn.brokers)
	}
	if got := metricsCfg.resolveGroup("sub-group"); got != "sub-group" {
		t.Fatalf("group with sub = %q, want sub-group", got)
	}
	if got := metricsCfg.resolveGroup(""); got != "default-group" {
		t.Fatalf("group fallback = %q, want default-group", got)
	}
	if metricsCfg.commitInterval != 2*time.Second || metricsCfg.startOffset != StartAtEarliest {
		t.Fatalf("metrics should inherit Default, got interval=%v start=%v", metricsCfg.commitInterval, metricsCfg.startOffset)
	}
}

func TestConfigValidation(t *testing.T) {
	conn := ConnConfig{Brokers: []string{"a:9092"}}
	senderBad := []struct {
		name string
		cfg  SenderConfig
	}{
		{"default topic set", SenderConfig{Conn: conn, Default: ProducerConfig{Topic: "x"}}},
		{"default conn set", SenderConfig{Conn: conn, Default: ProducerConfig{Conn: &conn}}},
		{"negative batch size", SenderConfig{Conn: conn, Default: ProducerConfig{BatchSize: -1}}},
		{"negative batch bytes", SenderConfig{Conn: conn, Default: ProducerConfig{BatchBytes: -1}}},
		{"negative batch timeout", SenderConfig{Conn: conn, Default: ProducerConfig{BatchTimeout: -time.Millisecond}}},
		{"unknown acks", SenderConfig{Conn: conn, Default: ProducerConfig{Acks: Acks(99)}}},
		{"unknown compression", SenderConfig{Conn: conn, Default: ProducerConfig{Compression: Compression(99)}}},
		{"empty topic key", SenderConfig{Conn: conn, Topics: map[string]ProducerConfig{"": {}}}},
		{"empty broker", SenderConfig{Conn: ConnConfig{Brokers: []string{""}}}},
		{"negative dial timeout", SenderConfig{Conn: ConnConfig{Brokers: []string{"a:9092"}, DialTimeout: -time.Second}}},
	}
	for _, tc := range senderBad {
		t.Run("sender/"+tc.name, func(t *testing.T) {
			if _, err := NewSender(tc.cfg); err == nil {
				t.Fatalf("expected error")
			}
		})
	}

	receiverBad := []struct {
		name string
		cfg  ReceiverConfig
	}{
		{"default topic set", ReceiverConfig{Conn: conn, Default: ConsumerConfig{Topic: "x"}}},
		{"default conn set", ReceiverConfig{Conn: conn, Default: ConsumerConfig{Conn: &conn}}},
		{"invalid commit interval", ReceiverConfig{Conn: conn, Default: ConsumerConfig{CommitInterval: -2 * time.Second}}},
		{"negative max wait", ReceiverConfig{Conn: conn, Default: ConsumerConfig{MaxWait: -time.Second}}},
		{"min exceeds max bytes", ReceiverConfig{Conn: conn, Default: ConsumerConfig{MinBytes: 100, MaxBytes: 50}}},
		{"unknown start offset", ReceiverConfig{Conn: conn, Default: ConsumerConfig{StartOffset: StartOffset(99)}}},
		{"negative drain timeout", ReceiverConfig{Conn: conn, Default: ConsumerConfig{DrainTimeout: -time.Second}}},
		{"empty topic key", ReceiverConfig{Conn: conn, Topics: map[string]ConsumerConfig{"": {}}}},
	}
	for _, tc := range receiverBad {
		t.Run("receiver/"+tc.name, func(t *testing.T) {
			if _, err := NewReceiver(tc.cfg); err == nil {
				t.Fatalf("expected error")
			}
		})
	}
}

func TestTLSAndSASL(t *testing.T) {
	tlsCfg := &tls.Config{ServerName: "kafka.internal"}
	conn := ConnConfig{
		Brokers:     []string{"a:9092"},
		TLS:         tlsCfg,
		SASL:        PlainAuth("user", "pass"),
		ClientID:    "orders-svc",
		DialTimeout: 3 * time.Second,
	}
	sender, err := NewSender(SenderConfig{Conn: conn})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	transport, ok := sender.defaultWriter.Transport.(*kafka.Transport)
	if !ok {
		t.Fatalf("writer transport = %T", sender.defaultWriter.Transport)
	}
	if transport.TLS != tlsCfg || transport.SASL == nil || transport.SASL.Name() != "PLAIN" {
		t.Fatalf("writer transport = %+v", transport)
	}
	if transport.ClientID != "orders-svc" || transport.DialTimeout != 3*time.Second {
		t.Fatalf("writer transport client/timeout = %q/%v", transport.ClientID, transport.DialTimeout)
	}

	receiver, err := NewReceiver(ReceiverConfig{Conn: conn})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	cfg, phys, _ := receiver.resolveSubscription("orders")
	dialer := cfg.readerConfig(phys, "g", nil).Dialer
	if dialer.TLS != tlsCfg || dialer.SASLMechanism == nil || dialer.SASLMechanism.Name() != "PLAIN" {
		t.Fatalf("reader dialer = %+v", dialer)
	}
	if dialer.ClientID != "orders-svc" || dialer.Timeout != 3*time.Second {
		t.Fatalf("reader dialer client/timeout = %q/%v", dialer.ClientID, dialer.Timeout)
	}
}

func TestSCRAMAuth(t *testing.T) {
	for _, tc := range []struct {
		algo SCRAMAlgorithm
		name string
	}{{SCRAMSHA256, "SCRAM-SHA-256"}, {SCRAMSHA512, "SCRAM-SHA-512"}} {
		m, err := SCRAMAuth("user", "pass", tc.algo)
		if err != nil {
			t.Fatalf("SCRAMAuth: %v", err)
		}
		if name := m.Name(); name != tc.name {
			t.Fatalf("algorithm %d: sasl mechanism = %q, want %q", tc.algo, name, tc.name)
		}
	}
	if _, err := SCRAMAuth("user", "pass", SCRAMAlgorithm(99)); err == nil || !strings.Contains(err.Error(), "SCRAM auth") {
		t.Fatalf("unknown SCRAM algorithm should fail, got %v", err)
	}
}

func TestAcksAndCompressionMapping(t *testing.T) {
	for _, tc := range []struct {
		acks Acks
		want kafka.RequiredAcks
	}{{RequireAll, kafka.RequireAll}, {RequireOne, kafka.RequireOne}, {RequireNone, kafka.RequireNone}} {
		if got := acksToKafka(tc.acks); got != tc.want {
			t.Fatalf("acks %v -> %d, want %d", tc.acks, got, tc.want)
		}
	}
	for _, tc := range []struct {
		in   Compression
		want kafka.Compression
	}{{NoCompression, 0}, {Gzip, kafka.Gzip}, {Snappy, kafka.Snappy}, {Lz4, kafka.Lz4}, {Zstd, kafka.Zstd}} {
		if got := compressionToKafka(tc.in); got != tc.want {
			t.Fatalf("compression %v -> %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestConfigureChainingRunsAfterBuiltins(t *testing.T) {
	var order []string
	sender, err := NewSender(SenderConfig{
		Conn: ConnConfig{Brokers: []string{"a:9092"}},
		Default: ProducerConfig{
			Acks:        RequireOne,
			Compression: Zstd,
			Configure: func(w *kafka.Writer) {
				order = append(order, "default")
				if w.RequiredAcks != kafka.RequireOne || w.Compression != kafka.Zstd {
					t.Errorf("override must see built-ins, got %v/%v", w.RequiredAcks, w.Compression)
				}
				w.BatchSize = 7
			},
		},
		Topics: map[string]ProducerConfig{
			"t": {
				Configure: func(w *kafka.Writer) {
					order = append(order, "topic")
					w.RequiredAcks = kafka.RequireNone
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()
	w := sender.routes["t"].writer
	if w.BatchSize != 7 || w.RequiredAcks != kafka.RequireNone {
		t.Fatalf("chained Configure not applied: %+v", w)
	}
	if len(order) < 2 || order[len(order)-2] != "default" || order[len(order)-1] != "topic" {
		t.Fatalf("configure call order = %v", order)
	}
}

func TestMessageMapping(t *testing.T) {
	out := toKafkaMessage("topic_orders_dev", &messaging.Message{
		Key:     "k-1",
		Payload: []byte("body"),
		Headers: messaging.Headers{"a": "1", "b": "2"},
	})
	if out.Topic != "topic_orders_dev" || string(out.Key) != "k-1" || string(out.Value) != "body" || len(out.Headers) != 2 {
		t.Fatalf("toKafkaMessage = %+v", out)
	}
	if keyless := toKafkaMessage("orders", messaging.NewMessage(nil)); keyless.Key != nil {
		t.Fatalf("an empty key must map to a nil key, got %q", keyless.Key)
	}

	now := time.Now()
	in := fromKafkaMessage("orders", kafka.Message{
		Topic:     "topic_orders_dev",
		Partition: 3,
		Offset:    42,
		Key:       []byte("k-1"),
		Value:     []byte("body"),
		Time:      now,
		Headers:   []kafka.Header{{Key: "a", Value: []byte("1")}},
	})
	if in.Key != "k-1" || string(in.Payload) != "body" || in.Destination != "orders" || in.Header("a") != "1" {
		t.Fatalf("fromKafkaMessage = %+v", in)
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
	if _, ok := Offset(messaging.NewMessage(nil)); ok {
		t.Fatalf("messages without metadata must report false")
	}
}

func TestSenderWithoutBroker(t *testing.T) {
	sender, err := NewSender(SenderConfig{Conn: ConnConfig{Brokers: []string{"127.0.0.1:1"}}})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer sender.Close()

	ctx := context.Background()
	if err := sender.Send(ctx, "orders"); err != nil {
		t.Fatalf("Send without messages = %v", err)
	}
	if err := sender.Send(ctx, "orders", nil); !errors.Is(err, messaging.ErrNilMessage) {
		t.Fatalf("Send with a nil message = %v", err)
	}
	if err := sender.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Close 幂等。
	if err := sender.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := sender.Send(ctx, "orders", messaging.NewMessage(nil)); err == nil {
		t.Fatalf("Send after Close must fail")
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
	if err := receiver.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestInvalidReaderConfigReturnsError(t *testing.T) {
	receiver, err := NewReceiver(ReceiverConfig{
		Conn: ConnConfig{Brokers: []string{"127.0.0.1:1"}},
		Default: ConsumerConfig{
			Configure: func(rc *kafka.ReaderConfig) {
				rc.Topic = "" // kafka-go 对这种配置会 panic
			},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	err = receiver.Receive(context.Background(), messaging.Subscription{Destination: "orders", Group: "g"},
		func(context.Context, *messaging.Message) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "invalid reader config") {
		t.Fatalf("expected an error instead of a panic, got %v", err)
	}
}

func TestKafkaLoggerBridge(t *testing.T) {
	var buf bytes.Buffer
	verbose := kafkaLogger{slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})), slog.LevelDebug}
	verbose.Printf("joined group %s (%d)", "g", 3)
	if !strings.Contains(buf.String(), "joined group g (3)") || !strings.Contains(buf.String(), "level=DEBUG") {
		t.Fatalf("unexpected log output %q", buf.String())
	}

	buf.Reset()
	quiet := kafkaLogger{slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})), slog.LevelDebug}
	quiet.Printf("noise")
	if buf.Len() != 0 {
		t.Fatalf("debug logs must be dropped below the level, got %q", buf.String())
	}
}

func TestWriteErrorIncludesTopicAndUnknownTopicHint(t *testing.T) {
	err := wrapWriteError("messaging-go-demo", "messaging-go-demo", "127.0.0.1:9092", 1, kafka.UnknownTopicOrPartition)
	if !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("wrapped error must preserve UnknownTopicOrPartition: %v", err)
	}
	want := `messaging/kafkago: topic "messaging-go-demo" does not exist on broker 127.0.0.1:9092 (write 1 message(s)):`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("got %q, want substring %q", err.Error(), want)
	}

	// 批量写返回 kafka.WriteErrors 且包含 UnknownTopicOrPartition 时也应识别。
	batchErr := wrapWriteError("prod.orders", "orders", "bi:9092", 2, kafka.WriteErrors{nil, kafka.UnknownTopicOrPartition})
	wantMapped := `messaging/kafkago: topic "prod.orders" (destination "orders") does not exist on broker bi:9092 (write 2 message(s)):`
	if !strings.Contains(batchErr.Error(), wantMapped) {
		t.Fatalf("got %q, want substring %q", batchErr.Error(), wantMapped)
	}

	// 普通错误也应明确标出 topic 名称。
	other := wrapWriteError("prod.orders", "orders", "bi:9092", 1, errors.New("dial timeout"))
	if !strings.Contains(other.Error(), `messaging/kafkago: write 1 message(s) to topic "prod.orders" (destination "orders"): dial timeout`) {
		t.Fatalf("unexpected generic error: %q", other.Error())
	}
}

func TestConsumerLoggerIncludesTopicAndGroup(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	l := consumerLogger(base, "prod.orders", "orders", "billing")
	l.Warn("kafka: fetch failed, retrying", "error", kafka.UnknownTopicOrPartition)
	out := buf.String()
	for _, sub := range []string{"topic=prod.orders", "group=billing", "destination=orders"} {
		if !strings.Contains(out, sub) {
			t.Fatalf("log %q missing %q", out, sub)
		}
	}

	// 物理名与逻辑名一致时不重复输出 destination。
	buf.Reset()
	consumerLogger(base, "orders", "orders", "billing").Warn("msg")
	if strings.Contains(buf.String(), "destination=") {
		t.Fatalf("unexpected duplicate destination attr in %q", buf.String())
	}
}
