package redis_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/redis"
	messagingloop "github.com/lynxland/messaging-go/internal/loop"
)

// testTimeout 是等待异步结果的上限。
const testTimeout = 10 * time.Second

type order struct {
	ID string `json:"id"`
}

func testLogger(t *testing.T) *slog.Logger {
	t.Helper()
	if os.Getenv("MESSAGING_REDIS_VERBOSE") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func subscribe(consumer *messaging.Consumer, destination string, handler messaging.HandlerFunc, opts ...messaging.SubscribeOption) error {
	return consumer.Subscribe(destination, handler, opts...)
}

func newKey(t *testing.T, client goredis.UniversalClient, kind string) string {
	t.Helper()
	name := fmt.Sprintf("mgo-it-%s-%d", kind, time.Now().UnixNano()%1_000_000_000)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		_ = client.Del(ctx, name, name+".DLT").Err()
	})
	return name
}

func newProducer(t *testing.T, sender messaging.Sender) *messaging.Producer {
	t.Helper()
	producer, err := messaging.NewProducer(sender, messaging.WithLogger(testLogger(t)))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	return producer
}

func newConsumer(t *testing.T, receiver messaging.Receiver, opts ...messaging.Option) *messaging.Consumer {
	t.Helper()
	opts = append([]messaging.Option{messaging.WithLogger(testLogger(t))}, opts...)
	consumer, err := messaging.NewConsumer(receiver, opts...)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	return consumer
}

func newStreamProducer(t *testing.T, client goredis.UniversalClient, def ...redis.StreamProducerConfig) *messaging.Producer {
	t.Helper()
	cfg := redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}}
	if len(def) > 0 {
		cfg.Default = def[0]
	}
	sender, err := redis.NewStreamSender(cfg)
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}
	return newProducer(t, sender)
}

func newStreamConsumer(t *testing.T, client goredis.UniversalClient, def redis.StreamConsumerConfig, consumerOpts ...messaging.Option) *messaging.Consumer {
	t.Helper()
	receiver, err := redis.NewStreamReceiver(redis.StreamReceiverConfig{
		Conn:    redis.ConnConfig{Client: client},
		Default: def,
	})
	if err != nil {
		t.Fatalf("NewStreamReceiver: %v", err)
	}
	return newConsumer(t, receiver, consumerOpts...)
}

func newPubSubConsumer(t *testing.T, client goredis.UniversalClient) *messaging.Consumer {
	t.Helper()
	receiver, err := redis.NewPubSubReceiver(redis.PubSubReceiverConfig{
		Conn: redis.ConnConfig{Client: client},
	})
	if err != nil {
		t.Fatalf("NewPubSubReceiver: %v", err)
	}
	return newConsumer(t, receiver)
}

func newShardProducer(t *testing.T, client goredis.UniversalClient, shards redis.ShardConfig) *messaging.Producer {
	t.Helper()
	sender, err := redis.NewShardPubSubSender(redis.ShardPubSubSenderConfig{
		Conn:   redis.ConnConfig{Client: client},
		Shards: shards,
	})
	if err != nil {
		t.Fatalf("NewShardPubSubSender: %v", err)
	}
	return newProducer(t, sender)
}

func newShardConsumer(t *testing.T, client goredis.UniversalClient, shards redis.ShardConfig) *messaging.Consumer {
	t.Helper()
	receiver, err := redis.NewShardPubSubReceiver(redis.ShardPubSubReceiverConfig{
		Conn:   redis.ConnConfig{Client: client},
		Shards: shards,
	})
	if err != nil {
		t.Fatalf("NewShardPubSubReceiver: %v", err)
	}
	return newConsumer(t, receiver)
}

func startConsumer(t *testing.T, consumer *messaging.Consumer) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() { errCh <- consumer.Start(ctx) }()
	return errCh
}

func stopConsumer(t *testing.T, consumer *messaging.Consumer, errCh <-chan error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := consumer.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case err := <-errCh:
		return err
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for Start to return")
		return nil
	}
}

func waitErr(t *testing.T, errCh <-chan error) error {
	t.Helper()
	select {
	case err := <-errCh:
		return err
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for Start to return")
		return nil
	}
}

func receive[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func receiveN[T any](t *testing.T, ch <-chan T, n int) []T {
	t.Helper()
	got := make([]T, 0, n)
	for range n {
		got = append(got, receive(t, "message", ch))
	}
	return got
}

func assertQuiet(t *testing.T, ch <-chan *messaging.Message, d time.Duration) {
	t.Helper()
	select {
	case msg := <-ch:
		t.Fatalf("unexpected message %q from %s", msg.Payload, msg.Destination)
	case <-time.After(d):
	}
}

func waitSubscribers(t *testing.T, client goredis.UniversalClient, want map[string]int) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		ok := true
		for channel, n := range want {
			if client.PubSubNumSub(context.Background(), channel).Val()[channel] != int64(n) {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("subscribers did not reach %v", want)
}

func waitGroups(t *testing.T, client goredis.UniversalClient, stream string, n int) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for len(client.XInfoGroups(context.Background(), stream).Val()) != n {
		if time.Now().After(deadline) {
			t.Fatalf("consumer groups on %s did not reach %d", stream, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func pendingCount(t *testing.T, client goredis.UniversalClient, stream, group string) int64 {
	t.Helper()
	return client.XPending(context.Background(), stream, group).Val().Count
}

func rawMessage(payload string) *messaging.Message {
	return messaging.NewMessage([]byte(payload))
}

func decodeOrder(t *testing.T, msg *messaging.Message) order {
	t.Helper()
	var o order
	if err := json.Unmarshal(msg.Payload, &o); err != nil {
		t.Fatalf("decode payload %q: %v", msg.Payload, err)
	}
	return o
}

// ---------------------------------------------------------------------------
// 单元测试：用 miniredis 跑完整的收发流程，不需要 Redis 服务。
// 场景函数与集成测试共用（见 integration_test.go）。
// ---------------------------------------------------------------------------

func newMiniredis(t *testing.T) goredis.UniversalClient {
	t.Helper()
	s, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run: %v", err)
	}
	t.Cleanup(s.Close)
	client := goredis.NewClient(&goredis.Options{Addr: s.Addr(), Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestStreamScenarios(t *testing.T) {
	runStreamScenarios(t, newMiniredis(t))
}

func TestPubSubScenarios(t *testing.T) {
	runPubSubScenarios(t, newMiniredis(t))
}

func TestShardPubSubScenarios(t *testing.T) {
	runShardScenarios(t, newMiniredis(t))
}

func TestConstructorValidation(t *testing.T) {
	anyErr := errors.New("any")
	cases := []struct {
		name string
		cfg  redis.ShardPubSubSenderConfig
		want error
	}{
		{"no address", redis.ShardPubSubSenderConfig{}, redis.ErrNoAddrs},
		{"shards missing", redis.ShardPubSubSenderConfig{Conn: redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}}}, redis.ErrShardsRequired},
		{"negative shards", redis.ShardPubSubSenderConfig{Conn: redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}}, Shards: redis.ShardConfig{Shards: -1}}, anyErr},
		{"empty destination", redis.ShardPubSubSenderConfig{Conn: redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}}, Shards: redis.ShardConfig{Shards: 2, Channels: map[string][]string{"": {"a"}}}}, anyErr},
		{"no channels", redis.ShardPubSubSenderConfig{Conn: redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}}, Shards: redis.ShardConfig{Shards: 2, Channels: map[string][]string{"orders": nil}}}, anyErr},
		{"duplicate channel", redis.ShardPubSubSenderConfig{Conn: redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}}, Shards: redis.ShardConfig{Shards: 2, Channels: map[string][]string{"orders": {"a", "a"}}}}, anyErr},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sender, err := redis.NewShardPubSubSender(tc.cfg)
			if !errors.Is(err, tc.want) && !(tc.want == anyErr && err != nil) {
				t.Fatalf("NewShardPubSubSender returned %v, want %v", err, tc.want)
			}
			if sender != nil {
				t.Fatalf("expected no sender on error")
			}
		})
	}

	// Cluster 只有 0 号库。
	if _, err := redis.NewStreamSender(redis.StreamSenderConfig{
		Conn: redis.ConnConfig{Addrs: []string{"a:6379", "b:6379"}, DB: 1},
	}); err == nil {
		t.Fatalf("DB should be rejected for a cluster")
	}
	// Default 不允许填物理名或 Conn。
	if _, err := redis.NewStreamSender(redis.StreamSenderConfig{
		Conn:    redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}},
		Default: redis.StreamProducerConfig{Stream: "phys"},
	}); err == nil {
		t.Fatalf("Default.Stream should be rejected")
	}
	// 无全局 Conn 时，Streams 条目缺 Conn 应报 ErrNoAddrs。
	if _, err := redis.NewStreamSender(redis.StreamSenderConfig{
		Streams: map[string]redis.StreamProducerConfig{"order": {Stream: "stream_order"}},
	}); !errors.Is(err, redis.ErrNoAddrs) {
		t.Fatalf("stream without conn = %v, want ErrNoAddrs", err)
	}
	// MaxLen 与 ApproxMaxLen 不能同时大于 0。
	if _, err := redis.NewStreamSender(redis.StreamSenderConfig{
		Conn:    redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}},
		Default: redis.StreamProducerConfig{MaxLen: 10, ApproxMaxLen: 10},
	}); err == nil {
		t.Fatalf("both MaxLen and ApproxMaxLen positive should be rejected")
	}
	// 注入客户端时不需要地址。
	if s, err := redis.NewStreamSender(redis.StreamSenderConfig{
		Conn: redis.ConnConfig{Client: goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})},
	}); err != nil {
		t.Fatalf("NewStreamSender with an injected client: %v", err)
	} else {
		_ = s.Close()
	}
	// 只有一个地址时 DB 是允许的。
	if s, err := redis.NewPubSubReceiver(redis.PubSubReceiverConfig{
		Conn: redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}, DB: 1},
	}); err != nil {
		t.Fatalf("NewPubSubReceiver with a single address: %v", err)
	} else {
		_ = s.Close()
	}
}

func TestStreamLogicalMappingAndPerStreamOverrides(t *testing.T) {
	client := newMiniredis(t)
	ctx := context.Background()
	physA := newKey(t, client, "phys-a")
	physB := newKey(t, client, "phys-b")

	// 无全局 Conn，仅在 Streams 中声明；同时验证全局 ApproxMaxLen 被 NoTrim 覆写。
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{
		Default: redis.StreamProducerConfig{MaxLen: 3},
		Streams: map[string]redis.StreamProducerConfig{
			"order": {
				Conn:   &redis.ConnConfig{Client: client},
				Stream: physA,
			},
			"audit": {
				Conn:   &redis.ConnConfig{Client: client},
				Stream: physB,
				MaxLen: redis.NoTrim,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}
	defer sender.Close()

	if err := sender.Send(ctx, "unregistered", rawMessage("x")); !errors.Is(err, redis.ErrUnknownDestination) {
		t.Fatalf("Send unknown = %v, want ErrUnknownDestination", err)
	}
	for i := range 5 {
		if err := sender.Send(ctx, "order", rawMessage(fmt.Sprintf("o%d", i))); err != nil {
			t.Fatalf("Send(order): %v", err)
		}
		if err := sender.Send(ctx, "audit", rawMessage(fmt.Sprintf("a%d", i))); err != nil {
			t.Fatalf("Send(audit): %v", err)
		}
	}
	// order 继承 Default.MaxLen=3；audit 被 NoTrim 覆写保留全部 5 条。
	if n := client.XLen(ctx, physA).Val(); n != 3 {
		t.Fatalf("physA XLEN = %d, want 3", n)
	}
	if n := client.XLen(ctx, physB).Val(); n != 5 {
		t.Fatalf("physB XLEN = %d, want 5", n)
	}

	// 消费端同样无全局 Conn，验证逻辑名还原、MetaStream 与配置中显式 Group。
	receiver, err := redis.NewStreamReceiver(redis.StreamReceiverConfig{
		Streams: map[string]redis.StreamConsumerConfig{
			"order": {
				Conn:    &redis.ConnConfig{Client: client},
				Stream:  physA,
				Group:   "order-group",
				StartID: redis.StartAtEarliest,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewStreamReceiver: %v", err)
	}
	consumer := newConsumer(t, receiver)
	got := make(chan *messaging.Message, 10)
	// 不传 WithGroup：自动使用 Streams["order"].Group。
	if err := subscribe(consumer, "order", func(_ context.Context, msg *messaging.Message) error {
		got <- msg
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	msgs := receiveN(t, got, 3)
	for _, msg := range msgs {
		if msg.Destination != "order" {
			t.Fatalf("Destination = %q, want logical name %q", msg.Destination, "order")
		}
		if s, ok := redis.Stream(msg); !ok || s != physA {
			t.Fatalf("Stream = %q (%v), want %q", s, ok, physA)
		}
	}
	if err := stopConsumer(t, consumer, errCh); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Streams 场景
// ---------------------------------------------------------------------------

func runStreamScenarios(t *testing.T, client goredis.UniversalClient) {
	t.Run("ProduceAndConsume", func(t *testing.T) { testStreamProduceAndConsume(t, client) })
	t.Run("RequiresGroup", func(t *testing.T) { testStreamRequiresGroup(t, client) })
	t.Run("StartAtEarliest", func(t *testing.T) { testStreamStartAtEarliest(t, client) })
	t.Run("ResumesAfterRestart", func(t *testing.T) { testStreamResumesAfterRestart(t, client) })
	t.Run("FailedMessageIsRedelivered", func(t *testing.T) { testStreamFailedMessageIsRedelivered(t, client) })
	t.Run("ManualAck", func(t *testing.T) { testStreamManualAck(t, client) })
	t.Run("CompetingConsumers", func(t *testing.T) { testStreamCompetingConsumers(t, client) })
	t.Run("GroupsBroadcast", func(t *testing.T) { testStreamGroupsBroadcast(t, client) })
	t.Run("InterruptedHandlerIsNotAcknowledged", func(t *testing.T) { testStreamInterruptedHandler(t, client) })
	t.Run("DeadLetterQueue", func(t *testing.T) { testStreamDeadLetterQueue(t, client) })
	t.Run("MaxLen", func(t *testing.T) { testStreamMaxLen(t, client) })
}

func testStreamProduceAndConsume(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "stream")
	producer := newStreamProducer(t, client)
	consumer := newStreamConsumer(t, client, redis.StreamConsumerConfig{})

	received := make(chan *messaging.Message, 200)
	err := subscribe(consumer, stream, func(_ context.Context, msg *messaging.Message) error {
		received <- msg
		return nil
	}, messaging.WithGroup("billing"), messaging.WithConcurrency(4))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	waitGroups(t, client, stream, 1)

	const keys, perKey = 10, 3
	for i := range perKey {
		for k := range keys {
			id := fmt.Sprintf("o-%d", k)
			if err := producer.MarshalAndSend(ctx, stream, order{ID: id},
				messaging.WithKey(id),
				messaging.WithHeader("sequence", strconv.Itoa(i)),
				messaging.WithHeader("source", "test"),
			); err != nil {
				t.Fatalf("MarshalAndSend: %v", err)
			}
		}
	}

	lastSequence := make(map[string]int)
	for _, msg := range receiveN(t, received, keys*perKey) {
		sequence, err := strconv.Atoi(msg.Header("sequence"))
		if err != nil {
			t.Fatalf("sequence header = %q", msg.Header("sequence"))
		}
		if prev, ok := lastSequence[msg.Key]; ok && sequence != prev+1 {
			t.Fatalf("key %s processed out of order: sequence %d after %d", msg.Key, sequence, prev)
		}
		lastSequence[msg.Key] = sequence

		if msg.Destination != stream || msg.Header("source") != "test" || msg.Header(messaging.HeaderContentType) != messaging.ContentTypeJSON {
			t.Fatalf("unexpected message %+v, headers %v", msg, msg.Headers)
		}
		if o := decodeOrder(t, msg); o.ID != msg.Key {
			t.Fatalf("payload = %+v, key = %q", o, msg.Key)
		}
		if s, ok := redis.Stream(msg); !ok || s != stream {
			t.Fatalf("Stream = %q, %v", s, ok)
		}
		if id, ok := redis.StreamID(msg); !ok || id == "" {
			t.Fatalf("StreamID = %q, %v", id, ok)
		}
		if ts, ok := redis.Timestamp(msg); !ok || time.Since(ts) > time.Minute || ts.After(time.Now().Add(time.Minute)) {
			t.Fatalf("Timestamp = %v, %v", ts, ok)
		}
	}

	if err := stopConsumer(t, consumer, errCh); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
	if n := pendingCount(t, client, stream, "billing"); n != 0 {
		t.Fatalf("pending = %d, want 0", n)
	}
	groups := client.XInfoGroups(ctx, stream).Val()
	if len(groups) != 1 || groups[0].Consumers != 0 {
		t.Fatalf("groups = %+v, want one group without consumers", groups)
	}
}

func testStreamRequiresGroup(t *testing.T, client goredis.UniversalClient) {
	receiver, err := redis.NewStreamReceiver(redis.StreamReceiverConfig{
		Conn: redis.ConnConfig{Client: client},
	})
	if err != nil {
		t.Fatalf("NewStreamReceiver: %v", err)
	}
	err = receiver.Receive(context.Background(), messaging.Subscription{Destination: "orders"},
		func(context.Context, *messaging.Message) error { return nil })
	if !errors.Is(err, redis.ErrGroupRequired) {
		t.Fatalf("Receive without a group returned %v, want ErrGroupRequired", err)
	}
}

func testStreamStartAtEarliest(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "earliest")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}
	for i := range 3 {
		if err := sender.Send(ctx, stream, rawMessage(fmt.Sprintf("old-%d", i))); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}

	// 默认从最新开始：建组之前已经在 stream 里的消息不会投递。
	latest := newStreamConsumer(t, client, redis.StreamConsumerConfig{})
	latestGot := make(chan *messaging.Message, 10)
	if err := subscribe(latest, stream, func(_ context.Context, msg *messaging.Message) error {
		latestGot <- msg
		return nil
	}, messaging.WithGroup("latest")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	latestErr := startConsumer(t, latest)
	waitGroups(t, client, stream, 1)
	if err := sender.Send(ctx, stream, rawMessage("new")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if msg := receive(t, "new message", latestGot); string(msg.Payload) != "new" {
		t.Fatalf("payload = %q, want %q", msg.Payload, "new")
	}
	assertQuiet(t, latestGot, 500*time.Millisecond)
	if err := stopConsumer(t, latest, latestErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}

	// 从最早开始：已有的和新写入的都会投递。
	earliest := newStreamConsumer(t, client, redis.StreamConsumerConfig{StartID: redis.StartAtEarliest})
	earliestGot := make(chan *messaging.Message, 10)
	if err := subscribe(earliest, stream, func(_ context.Context, msg *messaging.Message) error {
		earliestGot <- msg
		return nil
	}, messaging.WithGroup("earliest")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	earliestErr := startConsumer(t, earliest)
	var payloads []string
	for _, msg := range receiveN(t, earliestGot, 4) {
		payloads = append(payloads, string(msg.Payload))
	}
	if strings.Join(payloads, ",") != "old-0,old-1,old-2,new" {
		t.Fatalf("payloads = %v", payloads)
	}
	if err := stopConsumer(t, earliest, earliestErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

func testStreamResumesAfterRestart(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "resume")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}

	consume := func() (*messaging.Consumer, <-chan error, <-chan *messaging.Message) {
		consumer := newStreamConsumer(t, client, redis.StreamConsumerConfig{})
		got := make(chan *messaging.Message, 20)
		if err := subscribe(consumer, stream, func(_ context.Context, msg *messaging.Message) error {
			got <- msg
			return nil
		}, messaging.WithGroup("resume")); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		return consumer, startConsumer(t, consumer), got
	}

	const first = 10
	a, aErr, aGot := consume()
	waitGroups(t, client, stream, 1)
	for i := range first {
		if err := sender.Send(ctx, stream, rawMessage(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	receiveN(t, aGot, first)
	if err := stopConsumer(t, a, aErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}

	b, bErr, bGot := consume()
	if err := sender.Send(ctx, stream, rawMessage("m10")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if msg := receive(t, "m10", bGot); string(msg.Payload) != "m10" {
		t.Fatalf("payload = %q, want m10", msg.Payload)
	}
	assertQuiet(t, bGot, 500*time.Millisecond)
	if err := stopConsumer(t, b, bErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

func testStreamFailedMessageIsRedelivered(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "redeliver")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}
	errBoom := errors.New("boom")

	first := newStreamConsumer(t, client, redis.StreamConsumerConfig{MinIdle: 300 * time.Millisecond})
	processed := make(chan string, 16)
	if err := subscribe(first, stream, func(_ context.Context, msg *messaging.Message) error {
		if string(msg.Payload) == "m2" {
			return errBoom
		}
		processed <- string(msg.Payload)
		return nil
	}, messaging.WithGroup("workers")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	firstErr := startConsumer(t, first)
	waitGroups(t, client, stream, 1)
	for i := 1; i <= 5; i++ {
		if err := sender.Send(ctx, stream, rawMessage(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	if err := waitErr(t, firstErr); !errors.Is(err, errBoom) {
		t.Fatalf("Start returned %v, want errBoom", err)
	}
	if payload := receive(t, "m1", processed); payload != "m1" {
		t.Fatalf("first processed message = %q, want m1", payload)
	}

	second := newStreamConsumer(t, client, redis.StreamConsumerConfig{MinIdle: 300 * time.Millisecond})
	redelivered := make(chan string, 16)
	if err := subscribe(second, stream, func(_ context.Context, msg *messaging.Message) error {
		redelivered <- string(msg.Payload)
		return nil
	}, messaging.WithGroup("workers")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	secondErr := startConsumer(t, second)
	got := receiveN(t, redelivered, 4)
	sort.Strings(got)
	if strings.Join(got, ",") != "m2,m3,m4,m5" {
		t.Fatalf("redelivered = %v, want m2 m3 m4 m5", got)
	}
	if err := stopConsumer(t, second, secondErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
	if n := pendingCount(t, client, stream, "workers"); n != 0 {
		t.Fatalf("pending = %d, want 0", n)
	}
}

func testStreamManualAck(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "manual")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}
	consumer := newStreamConsumer(t, client, redis.StreamConsumerConfig{})
	acked := make(chan string, 10)
	if err := subscribe(consumer, stream, func(ctx context.Context, msg *messaging.Message) error {
		acked <- string(msg.Payload)
		if string(msg.Payload) == "m1" {
			return msg.Ack(ctx)
		}
		return nil
	}, messaging.WithGroup("manual"), messaging.WithAckMode(messaging.AckManual)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	waitGroups(t, client, stream, 1)
	for _, payload := range []string{"m1", "m2"} {
		if err := sender.Send(ctx, stream, rawMessage(payload)); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	receive(t, "m1", acked)
	receive(t, "m2", acked)
	if err := waitErr(t, errCh); !errors.Is(err, messaging.ErrNotAcknowledged) {
		t.Fatalf("Start returned %v, want ErrNotAcknowledged", err)
	}
	if n := pendingCount(t, client, stream, "manual"); n != 1 {
		t.Fatalf("pending = %d, want 1", n)
	}
}

func testStreamCompetingConsumers(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "competing")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}

	const total = 40
	done := make(chan string, total)
	newWorker := func() (*messaging.Consumer, <-chan error) {
		consumer := newStreamConsumer(t, client, redis.StreamConsumerConfig{})
		if err := subscribe(consumer, stream, func(_ context.Context, msg *messaging.Message) error {
			done <- string(msg.Payload)
			return nil
		}, messaging.WithGroup("workers"), messaging.WithConcurrency(2)); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		return consumer, startConsumer(t, consumer)
	}
	a, aErr := newWorker()
	b, bErr := newWorker()
	waitGroups(t, client, stream, 1)

	for i := range total {
		if err := sender.Send(ctx, stream, rawMessage(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	seen := make(map[string]bool, total)
	for _, payload := range receiveN(t, done, total) {
		if seen[payload] {
			t.Fatalf("%s was processed twice", payload)
		}
		seen[payload] = true
	}
	if err := stopConsumer(t, a, aErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
	if err := stopConsumer(t, b, bErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

func testStreamGroupsBroadcast(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "groups")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}

	const total = 20
	billingGot := make(chan *messaging.Message, total)
	auditGot := make(chan *messaging.Message, total)
	billing := newStreamConsumer(t, client, redis.StreamConsumerConfig{})
	if err := subscribe(billing, stream, func(_ context.Context, msg *messaging.Message) error {
		billingGot <- msg
		return nil
	}, messaging.WithGroup("billing")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	audit := newStreamConsumer(t, client, redis.StreamConsumerConfig{})
	if err := subscribe(audit, stream, func(_ context.Context, msg *messaging.Message) error {
		auditGot <- msg
		return nil
	}, messaging.WithGroup("audit")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	billingErr := startConsumer(t, billing)
	auditErr := startConsumer(t, audit)

	waitGroups(t, client, stream, 2)
	for i := range total {
		if err := sender.Send(ctx, stream, rawMessage(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	if len(receiveN(t, billingGot, total)) != total || len(receiveN(t, auditGot, total)) != total {
		t.Fatalf("each group should receive every message")
	}
	if err := stopConsumer(t, billing, billingErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
	if err := stopConsumer(t, audit, auditErr); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

func testStreamInterruptedHandler(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "interrupt")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}

	started := make(chan struct{})
	handlerErr := make(chan error, 1)
	consumer := newStreamConsumer(t, client, redis.StreamConsumerConfig{DrainTimeout: 500 * time.Millisecond})
	if err := subscribe(consumer, stream, func(ctx context.Context, _ *messaging.Message) error {
		close(started)
		<-ctx.Done()
		handlerErr <- ctx.Err()
		return ctx.Err()
	}, messaging.WithGroup("workers")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	waitGroups(t, client, stream, 1)
	if err := sender.Send(ctx, stream, rawMessage("m1")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	receive(t, "handler to start", started)

	if err := stopConsumer(t, consumer, errCh); !errors.Is(err, messagingloop.ErrDrainTimeout) {
		t.Fatalf("Start returned %v, want ErrDrainTimeout", err)
	}
	if err := receive(t, "handler error", handlerErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("handler ctx error = %v, want context.Canceled", err)
	}
	if n := pendingCount(t, client, stream, "workers"); n != 1 {
		t.Fatalf("pending = %d, want 1", n)
	}
}

func testStreamDeadLetterQueue(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "dlq")
	producer := newStreamProducer(t, client)
	consumer := newStreamConsumer(t, client, redis.StreamConsumerConfig{}, messaging.WithErrorHandler(messaging.DLQErrorHandler(producer, "")))

	handled := make(chan string, 10)
	if err := subscribe(consumer, stream, func(_ context.Context, msg *messaging.Message) error {
		if string(msg.Payload) == "bad" {
			return errors.New("poison")
		}
		handled <- string(msg.Payload)
		return nil
	}, messaging.WithGroup("billing")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	waitGroups(t, client, stream, 1)

	if err := producer.Send(ctx, stream, rawMessage("good-1")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	receive(t, "good-1", handled)
	if err := producer.Send(ctx, stream, rawMessage("bad")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := producer.Send(ctx, stream, rawMessage("good-2")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if payload := receive(t, "good-2", handled); payload != "good-2" {
		t.Fatalf("payload = %q, want good-2", payload)
	}
	if err := stopConsumer(t, consumer, errCh); err != nil {
		t.Fatalf("Start returned %v, want nil: the subscription should keep running", err)
	}

	entries := client.XRange(ctx, stream+".DLT", "-", "+").Val()
	if len(entries) != 1 {
		t.Fatalf("dead letter entries = %d, want 1", len(entries))
	}
	fields := entries[0].Values
	if fields["payload"] != "bad" || fields["h:"+messaging.HeaderOriginalDestination] != stream || fields["h:"+messaging.HeaderError] == "" {
		t.Fatalf("dead letter entry = %v", fields)
	}
}

func testStreamMaxLen(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	stream := newKey(t, client, "maxlen")
	sender, err := redis.NewStreamSender(redis.StreamSenderConfig{
		Conn:    redis.ConnConfig{Client: client},
		Default: redis.StreamProducerConfig{MaxLen: 5},
	})
	if err != nil {
		t.Fatalf("NewStreamSender: %v", err)
	}
	msgs := make([]*messaging.Message, 10)
	for i := range msgs {
		msgs[i] = rawMessage(fmt.Sprintf("m%d", i))
	}
	if err := sender.Send(ctx, stream, msgs...); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if n := client.XLen(ctx, stream).Val(); n != 5 {
		t.Fatalf("XLEN = %d, want 5", n)
	}
	first := client.XRange(ctx, stream, "-", "+").Val()[0]
	if first.Values["payload"] != "m5" {
		t.Fatalf("oldest entry = %v, want m5", first.Values)
	}
}

// ---------------------------------------------------------------------------
// Pub/Sub 场景
// ---------------------------------------------------------------------------

func runPubSubScenarios(t *testing.T, client goredis.UniversalClient) {
	t.Run("Broadcast", func(t *testing.T) { testPubSubBroadcast(t, client) })
	t.Run("RejectsGroup", func(t *testing.T) { testPubSubRejectsGroup(t, client) })
	t.Run("RawPayloadPassesThrough", func(t *testing.T) { testPubSubRawPayload(t, client) })
}

func testPubSubBroadcast(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	channel := newKey(t, client, "pubsub")
	sender, err := redis.NewPubSubSender(redis.PubSubSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewPubSubSender: %v", err)
	}
	producer := newProducer(t, sender)

	const total = 5
	consumers := make([]*messaging.Consumer, 2)
	errChs := make([]<-chan error, 2)
	got := make([]chan *messaging.Message, 2)
	want := map[string]int{channel: len(consumers)}
	for i := range consumers {
		consumers[i] = newPubSubConsumer(t, client)
		got[i] = make(chan *messaging.Message, total)
		if err := subscribe(consumers[i], channel, func(_ context.Context, msg *messaging.Message) error {
			got[i] <- msg
			return nil
		}); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		errChs[i] = startConsumer(t, consumers[i])
	}
	waitSubscribers(t, client, want)

	for i := range total {
		id := fmt.Sprintf("o-%d", i)
		if err := producer.MarshalAndSend(ctx, channel, order{ID: id},
			messaging.WithKey(id), messaging.WithHeader("source", "test")); err != nil {
			t.Fatalf("MarshalAndSend: %v", err)
		}
	}
	for i := range consumers {
		for _, msg := range receiveN(t, got[i], total) {
			if msg.Destination != channel || msg.Header("source") != "test" || msg.Header(messaging.HeaderContentType) != messaging.ContentTypeJSON {
				t.Fatalf("unexpected message %+v, headers %v", msg, msg.Headers)
			}
			if o := decodeOrder(t, msg); o.ID != msg.Key {
				t.Fatalf("payload = %+v, key = %q", o, msg.Key)
			}
			if ch, ok := redis.Channel(msg); !ok || ch != channel {
				t.Fatalf("Channel = %q, %v", ch, ok)
			}
			if _, ok := redis.StreamID(msg); ok {
				t.Fatalf("pub/sub messages should not carry a stream ID")
			}
		}
	}
	for i := range consumers {
		if err := stopConsumer(t, consumers[i], errChs[i]); err != nil {
			t.Fatalf("Start returned %v, want nil", err)
		}
	}
}

func testPubSubRejectsGroup(t *testing.T, client goredis.UniversalClient) {
	receiver, err := redis.NewPubSubReceiver(redis.PubSubReceiverConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewPubSubReceiver: %v", err)
	}
	err = receiver.Receive(context.Background(), messaging.Subscription{Destination: "events", Group: "billing"},
		func(context.Context, *messaging.Message) error { return nil })
	if !errors.Is(err, redis.ErrGroupNotSupported) {
		t.Fatalf("Receive with a group returned %v, want ErrGroupNotSupported", err)
	}
}

func testPubSubRawPayload(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	channel := newKey(t, client, "raw")
	consumer := newPubSubConsumer(t, client)
	got := make(chan *messaging.Message, 10)
	if err := subscribe(consumer, channel, func(_ context.Context, msg *messaging.Message) error {
		got <- msg
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	waitSubscribers(t, client, map[string]int{channel: 1})

	if err := client.Publish(ctx, channel, "plain text").Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	msg := receive(t, "raw message", got)
	if string(msg.Payload) != "plain text" || msg.Key != "" || len(msg.Headers) != 0 || msg.Destination != channel {
		t.Fatalf("unexpected message %+v, headers %v", msg, msg.Headers)
	}

	sender, err := redis.NewPubSubSender(redis.PubSubSenderConfig{Conn: redis.ConnConfig{Client: client}})
	if err != nil {
		t.Fatalf("NewPubSubSender: %v", err)
	}
	if err := sender.Send(ctx, channel); err != nil {
		t.Fatalf("Send without messages = %v, want nil", err)
	}
	if err := sender.Send(ctx, channel, nil); !errors.Is(err, messaging.ErrNilMessage) {
		t.Fatalf("Send(nil) = %v, want ErrNilMessage", err)
	}
	if err := stopConsumer(t, consumer, errCh); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

// ---------------------------------------------------------------------------
// Shard Pub/Sub 场景
// ---------------------------------------------------------------------------

func runShardScenarios(t *testing.T, client goredis.UniversalClient) {
	t.Run("RoundRobinAndKeyAffinity", func(t *testing.T) { testShardRoundRobinAndKeyAffinity(t, client) })
	t.Run("ReceiverGetsAllShards", func(t *testing.T) { testShardReceiverGetsAllShards(t, client) })
	t.Run("ExplicitChannels", func(t *testing.T) { testShardExplicitChannels(t, client) })
	t.Run("RejectsGroup", func(t *testing.T) { testShardRejectsGroup(t, client) })
}

func rawSubscriber(t *testing.T, client goredis.UniversalClient, channel string) <-chan *goredis.Message {
	t.Helper()
	subscription := client.Subscribe(context.Background(), channel)
	t.Cleanup(func() { _ = subscription.Close() })
	return subscription.Channel()
}

func testShardRoundRobinAndKeyAffinity(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	dest := newKey(t, client, "shard")
	producer := newShardProducer(t, client, redis.ShardConfig{Shards: 3})

	shards := []string{dest + "#0", dest + "#1", dest + "#2"}
	channels := make([]<-chan *goredis.Message, len(shards))
	want := map[string]int{}
	for i, shard := range shards {
		channels[i] = rawSubscriber(t, client, shard)
		want[shard] = 1
	}
	waitSubscribers(t, client, want)

	msgs := make([]*messaging.Message, 9)
	for i := range msgs {
		msgs[i] = rawMessage(fmt.Sprintf("m%d", i))
	}
	if err := producer.Send(ctx, dest, msgs...); err != nil {
		t.Fatalf("Send: %v", err)
	}
	for i, shard := range shards {
		for _, m := range receiveN(t, channels[i], 3) {
			if m.Channel != shard {
				t.Fatalf("message channel = %q, want %q", m.Channel, shard)
			}
		}
	}

	keyed := make([]*messaging.Message, 5)
	for i := range keyed {
		keyed[i] = messaging.NewMessage([]byte(fmt.Sprintf("k%d", i)), messaging.WithKey("o-1"))
	}
	if err := producer.Send(ctx, dest, keyed...); err != nil {
		t.Fatalf("Send: %v", err)
	}
	all := make(chan *goredis.Message, len(keyed))
	for _, ch := range channels {
		go func() {
			for m := range ch {
				all <- m
			}
		}()
	}
	seen := map[string]int{}
	for _, m := range receiveN(t, all, len(keyed)) {
		seen[m.Channel]++
	}
	if len(seen) != 1 {
		t.Fatalf("keyed messages spread over %d shards (%v), want 1", len(seen), seen)
	}
}

func testShardReceiverGetsAllShards(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	dest := newKey(t, client, "shardrx")
	shardsCfg := redis.ShardConfig{Shards: 3}
	producer := newShardProducer(t, client, shardsCfg)
	consumer := newShardConsumer(t, client, shardsCfg)

	got := make(chan *messaging.Message, 10)
	if err := subscribe(consumer, dest, func(_ context.Context, msg *messaging.Message) error {
		got <- msg
		return nil
	}, messaging.WithConcurrency(4)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	waitSubscribers(t, client, map[string]int{dest + "#0": 1, dest + "#1": 1, dest + "#2": 1})

	const total = 6
	msgs := make([]*messaging.Message, total)
	for i := range msgs {
		msgs[i] = rawMessage(fmt.Sprintf("m%d", i))
	}
	if err := producer.Send(ctx, dest, msgs...); err != nil {
		t.Fatalf("Send: %v", err)
	}
	shards := map[string]bool{dest + "#0": false, dest + "#1": false, dest + "#2": false}
	for _, msg := range receiveN(t, got, total) {
		if msg.Destination != dest {
			t.Fatalf("destination = %q, want %q", msg.Destination, dest)
		}
		ch, ok := redis.Channel(msg)
		if !ok || !strings.HasPrefix(ch, dest+"#") {
			t.Fatalf("Channel = %q, %v", ch, ok)
		}
		shards[ch] = true
	}
	for shard, seen := range shards {
		if !seen {
			t.Fatalf("no message arrived on shard %s", shard)
		}
	}
	if err := stopConsumer(t, consumer, errCh); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

func testShardExplicitChannels(t *testing.T, client goredis.UniversalClient) {
	ctx := context.Background()
	dest := newKey(t, client, "explicit")
	first, second := dest+"-a", dest+"-b"
	shardsCfg := redis.ShardConfig{Channels: map[string][]string{dest: {first, second}}}
	producer := newShardProducer(t, client, shardsCfg)
	consumer := newShardConsumer(t, client, shardsCfg)

	got := make(chan *messaging.Message, 10)
	if err := subscribe(consumer, dest, func(_ context.Context, msg *messaging.Message) error {
		got <- msg
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errCh := startConsumer(t, consumer)
	waitSubscribers(t, client, map[string]int{first: 1, second: 1})

	msgs := make([]*messaging.Message, 4)
	for i := range msgs {
		msgs[i] = rawMessage(fmt.Sprintf("m%d", i))
	}
	if err := producer.Send(ctx, dest, msgs...); err != nil {
		t.Fatalf("Send: %v", err)
	}
	seen := map[string]bool{}
	for _, msg := range receiveN(t, got, len(msgs)) {
		ch, _ := redis.Channel(msg)
		seen[ch] = true
		if msg.Destination != dest || (ch != first && ch != second) {
			t.Fatalf("unexpected message from %q, destination %q", ch, msg.Destination)
		}
	}
	if len(seen) != 2 {
		t.Fatalf("messages arrived on %d of the explicit channels, want 2", len(seen))
	}
	if err := producer.Send(ctx, dest+"-other", rawMessage("x")); err == nil {
		t.Fatalf("Send to a destination without shards should fail")
	}
	if err := stopConsumer(t, consumer, errCh); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

func testShardRejectsGroup(t *testing.T, client goredis.UniversalClient) {
	receiver, err := redis.NewShardPubSubReceiver(redis.ShardPubSubReceiverConfig{
		Conn:   redis.ConnConfig{Client: client},
		Shards: redis.ShardConfig{Shards: 2},
	})
	if err != nil {
		t.Fatalf("NewShardPubSubReceiver: %v", err)
	}
	err = receiver.Receive(context.Background(), messaging.Subscription{Destination: "events", Group: "billing"},
		func(context.Context, *messaging.Message) error { return nil })
	if !errors.Is(err, redis.ErrGroupNotSupported) {
		t.Fatalf("Receive with a group returned %v, want ErrGroupNotSupported", err)
	}
}
