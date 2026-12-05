package inttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxland/messaging-go"
)

// errBoom 是场景中让 handler 失败用的错误。
var errBoom = errors.New("boom")

// consumeTimeout 是等待消息到达、消费者停止等的最长时间。
const consumeTimeout = 60 * time.Second

// item 是一条被处理的消息。
type item struct {
	key, payload string
	msg          *messaging.Message
}

// collector 线程安全地收集处理过的消息。
type collector struct {
	mu     sync.Mutex
	items  []item
	notify chan struct{}
}

func newCollector() *collector {
	return &collector{notify: make(chan struct{}, 4096)}
}

// add 记录一条消息；payload 为空时取消息体。
func (c *collector) add(msg *messaging.Message, payload ...string) {
	body := string(msg.Payload)
	if len(payload) > 0 {
		body = payload[0]
	}
	c.mu.Lock()
	c.items = append(c.items, item{key: msg.Key, payload: body, msg: msg})
	c.mu.Unlock()
	c.notify <- struct{}{}
}

func (c *collector) snapshot() []item {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.items)
}

func (c *collector) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// waitFor 等待收集到至少 n 条消息。
func (c *collector) waitFor(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(consumeTimeout)
	for c.size() < n {
		select {
		case <-c.notify:
		case <-deadline:
			t.Fatalf("timed out waiting for %d messages, got %d", n, c.size())
		}
	}
}

// assertQuiet 确认一段时间内没有新消息到达，且总数恰好为 want。
func (c *collector) assertQuiet(t *testing.T, want int) {
	t.Helper()
	time.Sleep(1500 * time.Millisecond)
	if got := c.size(); got != want {
		t.Fatalf("expected exactly %d messages, got %d: %v", want, got, payloads(c.snapshot()))
	}
}

func payloads(items []item) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.payload
	}
	return out
}

func sortedPayloads(items []item) []string {
	out := payloads(items)
	slices.Sort(out)
	return out
}

func collectorHandler(c *collector) messaging.HandlerFunc {
	return func(_ context.Context, msg *messaging.Message) error {
		c.add(msg)
		return nil
	}
}

// start 在后台启动消费者，返回 Start 的结果通道。
func start(t *testing.T, consumer *messaging.Consumer) <-chan error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() { errCh <- consumer.Start(context.Background()) }()
	return errCh
}

// expectStopped 等待 Start 返回 nil。
func expectStopped(t *testing.T, errCh <-chan error) {
	t.Helper()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Start = %v, want nil", err)
		}
	case <-time.After(consumeTimeout):
		t.Fatalf("Start did not return")
	}
}

// expectFailed 等待 Start 返回包含 target 的错误。
func expectFailed(t *testing.T, errCh <-chan error, target error) {
	t.Helper()
	select {
	case err := <-errCh:
		if !errors.Is(err, target) {
			t.Fatalf("Start = %v, want %v", err, target)
		}
	case <-time.After(consumeTimeout):
		t.Fatalf("timed out waiting for the consumer to stop with %v", target)
	}
}

type order struct {
	ID   int      `json:"id"`
	Tags []string `json:"tags"`
}

// send 往 topic 发送一条消息。
func send(t *testing.T, producer *messaging.Producer, topic, key, body string) {
	t.Helper()
	if err := producer.Send(context.Background(), topic, messaging.NewMessage([]byte(body), messaging.WithKey(key))); err != nil {
		t.Fatalf("Send: %v", err)
	}
}

// sendAll 把 bodies 一次性批量发送到 topic，全部使用同一个 Key。
func sendAll(t *testing.T, producer *messaging.Producer, topic, key string, bodies ...string) {
	t.Helper()
	msgs := make([]*messaging.Message, len(bodies))
	for i, body := range bodies {
		msgs[i] = messaging.NewMessage([]byte(body), messaging.WithKey(key))
	}
	if err := producer.SendBatch(context.Background(), topic, msgs); err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
}

// numbers 生成 ["from", "to") 的十进制字符串。
func numbers(from, to int) []string {
	out := make([]string, to-from)
	for i := from; i < to; i++ {
		out[i-from] = strconv.Itoa(i)
	}
	return out
}

// testProduceAndConsume 覆盖：JSON 编解码、Key/Headers、元数据、并发下的同 Key 顺序、同 Key 同分区。
func testProduceAndConsume(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	const keys, perKey = 20, 10
	topic := c.newTopic(t, 4)
	producer := c.sender(t, d)
	consumer := c.consumer(t, d, ReceiverOptions{FromEarliest: true})

	got := newCollector()
	err := messaging.SubscribeTyped[order](consumer, topic, func(_ context.Context, msg *messaging.TypedMessage[order]) error {
		got.add(msg.Message, strconv.Itoa(msg.Payload.ID))
		return nil
	}, messaging.WithGroup(c.newGroup()), messaging.WithConcurrency(4))
	if err != nil {
		t.Fatalf("SubscribeTyped: %v", err)
	}
	startErr := start(t, consumer)

	// 按轮次排列：同一 Key 的消息在全局上穿插出现，一次批量发送。
	msgs := make([]*messaging.Message, 0, keys*perKey)
	for seq := range perKey {
		for k := range keys {
			body, _ := json.Marshal(order{ID: k*100 + seq, Tags: []string{"a"}})
			msgs = append(msgs, messaging.NewMessage(body,
				messaging.WithKey(fmt.Sprintf("key-%02d", k)),
				messaging.WithHeader("seq", strconv.Itoa(seq)),
				messaging.WithHeader(messaging.HeaderContentType, messaging.ContentTypeJSON),
			))
		}
	}
	if err := producer.SendBatch(context.Background(), topic, msgs); err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	got.waitFor(t, keys*perKey)
	if err := stop(consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErr)

	items := got.snapshot()
	ids := map[string]bool{}
	partitions := map[string]int32{}
	lastSeq := map[string]int{}
	for _, it := range items {
		if ids[it.payload] {
			t.Fatalf("message %s was delivered twice", it.payload)
		}
		ids[it.payload] = true
		k, _ := strconv.Atoi(strings.TrimPrefix(it.key, "key-"))
		seq, _ := strconv.Atoi(it.msg.Header("seq"))
		if strconv.Itoa(k*100+seq) != it.payload {
			t.Fatalf("decoded id %s does not match key %s + header seq %s", it.payload, it.key, it.msg.Header("seq"))
		}
		if it.msg.Header(messaging.HeaderContentType) != messaging.ContentTypeJSON || it.msg.Header(messaging.HeaderID) == "" {
			t.Fatalf("standard headers are missing: %v", it.msg.Headers)
		}
		if it.msg.Destination != topic {
			t.Fatalf("destination = %q", it.msg.Destination)
		}
		partition, ok := d.Partition(it.msg)
		if !ok || partition < 0 || partition >= 4 {
			t.Fatalf("partition metadata = %d, %v", partition, ok)
		}
		if offset, ok := d.Offset(it.msg); !ok || offset < 0 {
			t.Fatalf("offset metadata = %d, %v", offset, ok)
		}
		// 相同 Key 必须落在相同分区（与 Java 客户端一致的 Murmur2 分区）。
		if prev, seen := partitions[it.key]; seen && prev != partition {
			t.Fatalf("key %s was written to partitions %d and %d", it.key, prev, partition)
		}
		partitions[it.key] = partition

		// 并发 4 个 worker：同一 Key 的消息保持顺序。
		if prev, seen := lastSeq[it.key]; seen && seq <= prev {
			t.Fatalf("key %s processed out of order: seq %d after %d", it.key, seq, prev)
		}
		lastSeq[it.key] = seq
	}
	if len(partitions) < 2 {
		t.Fatalf("keys should spread over several partitions, got %v", partitions)
	}
}

// testCommitsPersist 覆盖：提交过的位移在消费者重启后不会被重复消费。
//
// 使用单分区 topic：没有提交位移的分区会按默认策略从"最新"开始，多分区时
// （无 Key 消息可能落到尚无位移的分区）无法确定新消费者应收到多少条。
func testCommitsPersist(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	topic := c.newTopic(t, 1)
	group := c.newGroup()
	producer := c.sender(t, d)

	first := newCollector()
	consumerA := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	if err := consumerA.Subscribe(topic, collectorHandler(first), messaging.WithGroup(group)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrA := start(t, consumerA)
	sendAll(t, producer, topic, "", numbers(0, 30)...)
	first.waitFor(t, 30)
	if err := stop(consumerA); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrA)

	sendAll(t, producer, topic, "", numbers(30, 45)...)
	second := newCollector()
	consumerB := c.consumer(t, d, ReceiverOptions{})
	// 新的 Receiver、同一个消费组：从已提交的位置继续，不需要再指定起始位移。
	if err := consumerB.Subscribe(topic, collectorHandler(second), messaging.WithGroup(group)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrB := start(t, consumerB)
	second.waitFor(t, 15)
	second.assertQuiet(t, 15) // 前 30 条已提交，不应再被消费
	if err := stop(consumerB); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrB)
	// 续读的消费者收到恰好 30..44：没有重复消费已提交的前 30 条。
	if got := sortedPayloads(second.snapshot()); len(got) != 15 || !slices.Contains(got, "30") || !slices.Contains(got, "44") {
		t.Fatalf("second consumer should receive exactly messages 30..44, got %v", got)
	}
}

// testPeriodicCommitPersists 覆盖：设置较长 CommitInterval 时，优雅停止的 Flush 仍会把全部已处理位移提交到 broker。
func testPeriodicCommitPersists(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	topic := c.newTopic(t, 1)
	group := c.newGroup()
	producer := c.sender(t, d)

	first := newCollector()
	consumerA := c.consumer(t, d, ReceiverOptions{FromEarliest: true, CommitInterval: 10 * time.Second})
	if err := consumerA.Subscribe(topic, collectorHandler(first), messaging.WithGroup(group)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrA := start(t, consumerA)
	sendAll(t, producer, topic, "k", numbers(0, 10)...)
	first.waitFor(t, 10)
	if err := stop(consumerA); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrA)

	sendAll(t, producer, topic, "k", numbers(10, 15)...)
	second := newCollector()
	consumerB := c.consumer(t, d, ReceiverOptions{})
	if err := consumerB.Subscribe(topic, collectorHandler(second), messaging.WithGroup(group)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrB := start(t, consumerB)
	second.waitFor(t, 5)
	second.assertQuiet(t, 5)
	if err := stop(consumerB); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrB)
}

// testLogicalToPhysicalMapping 覆盖：逻辑 topic 映射到物理 topic、显式配置消费组、msg.Destination 还原为逻辑名。
func testLogicalToPhysicalMapping(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	physical := c.newTopic(t, 1)
	group := c.newGroup()
	const logical = "order"

	producer := c.sender(t, d, SenderOptions{LogicalTopic: logical, PhysicalTopic: physical})
	consumer := c.consumer(t, d, ReceiverOptions{
		FromEarliest:  true,
		LogicalTopic:  logical,
		PhysicalTopic: physical,
		ExplicitGroup: group,
	})

	got := newCollector()
	// 消费组已在驱动配置中显式指定，业务订阅无需重复传 WithGroup。
	if err := consumer.Subscribe(logical, collectorHandler(got)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErr := start(t, consumer)
	sendAll(t, producer, logical, "k", "m1", "m2")
	got.waitFor(t, 2)
	if err := stop(consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErr)

	for _, it := range got.snapshot() {
		if it.msg.Destination != logical {
			t.Fatalf("Destination = %q, want logical %q", it.msg.Destination, logical)
		}
		if phys, ok := d.Topic(it.msg); !ok || phys != physical {
			t.Fatalf("Topic metadata = %q (%v), want %q", phys, ok, physical)
		}
	}
}

// testFailedMessageIsRedelivered 覆盖：处理失败会让订阅停止且不提交；重启后从失败的那条开始重新投递。
func testFailedMessageIsRedelivered(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	topic := c.newTopic(t, 2)
	group := c.newGroup()
	producer := c.sender(t, d)
	sendAll(t, producer, topic, "k", "m1", "m2", "m3", "m4", "m5")

	failing := newCollector()
	consumerA := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	err := consumerA.Subscribe(topic, func(_ context.Context, msg *messaging.Message) error {
		failing.add(msg)
		if string(msg.Payload) == "m3" {
			return errBoom
		}
		return nil
	}, messaging.WithGroup(group))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	expectFailed(t, start(t, consumerA), errBoom)
	// 同一 Key：串行处理，失败之后的 m4、m5 不得被处理。
	if got := payloads(failing.snapshot()); !slices.Equal(got, []string{"m1", "m2", "m3"}) {
		t.Fatalf("failing consumer processed %v, want [m1 m2 m3]", got)
	}

	retry := newCollector()
	consumerB := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	if err := consumerB.Subscribe(topic, collectorHandler(retry), messaging.WithGroup(group)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrB := start(t, consumerB)
	retry.waitFor(t, 3)
	retry.assertQuiet(t, 3)
	if err := stop(consumerB); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrB)
	// 至少一次：失败的 m3 及其后未处理的 m4、m5 被重新投递。
	if got := sortedPayloads(retry.snapshot()); !slices.Equal(got, []string{"m3", "m4", "m5"}) {
		t.Fatalf("redelivered %v, want [m3 m4 m5]", got)
	}
}

// testDeadLetterQueue 覆盖：DLQErrorHandler 把失败消息转入死信队列后，主订阅继续消费。
func testDeadLetterQueue(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	topic := c.newTopic(t, 1)
	c.createTopic(t, topic+".DLT", 1)
	producer := c.sender(t, d)

	dead := newCollector()
	dlq := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	if err := dlq.Subscribe(topic+".DLT", collectorHandler(dead), messaging.WithGroup(c.newGroup())); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrDlq := start(t, dlq)

	main := newCollector()
	consumer := c.consumer(t, d, ReceiverOptions{FromEarliest: true}, messaging.WithErrorHandler(messaging.DLQErrorHandler(producer, "")))
	if err := consumer.Subscribe(topic, func(_ context.Context, msg *messaging.Message) error {
		main.add(msg)
		if string(msg.Payload) == "bad" {
			return errBoom
		}
		return nil
	}, messaging.WithGroup(c.newGroup())); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrMain := start(t, consumer)

	sendAll(t, producer, topic, "k", "good-1", "bad", "good-2")
	dead.waitFor(t, 1)
	main.waitFor(t, 3)
	main.assertQuiet(t, 3)
	// bad 被交给 ErrorHandler 转入死信队列后视为已处理：主订阅处理了全部三条，且没有重复投递。
	if got := payloads(main.snapshot()); !slices.Equal(got, []string{"good-1", "bad", "good-2"}) {
		t.Fatalf("main consumer processed %v, want [good-1 bad good-2]", got)
	}
	delivered := dead.snapshot()[0]
	if delivered.payload != "bad" || delivered.key != "k" {
		t.Fatalf("dead letter = %+v", delivered)
	}
	if delivered.msg.Header(messaging.HeaderOriginalDestination) != topic ||
		!strings.Contains(delivered.msg.Header(messaging.HeaderError), errBoom.Error()) {
		t.Fatalf("dead letter headers = %v", delivered.msg.Headers)
	}
	if err := stop(consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrMain)
	if err := stop(dlq); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrDlq)
}

// testManualAck 覆盖：手动确认模式下必须显式 Ack，否则按失败处理并停止，且不会被提交。
func testManualAck(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	topic := c.newTopic(t, 2)
	group := c.newGroup()
	producer := c.sender(t, d)
	sendAll(t, producer, topic, "k", numbers(0, 6)...)

	// 显式 Ack：正常消费并提交。
	acked := newCollector()
	consumerA := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	err := consumerA.Subscribe(topic, func(ctx context.Context, msg *messaging.Message) error {
		acked.add(msg)
		return msg.Ack(ctx)
	}, messaging.WithGroup(group), messaging.WithAckMode(messaging.AckManual))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrA := start(t, consumerA)
	acked.waitFor(t, 6)
	if err := stop(consumerA); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrA)

	// 不 Ack 就返回：失败并停止。
	send(t, producer, topic, "k", "6")
	lazy := newCollector()
	consumerB := c.consumer(t, d, ReceiverOptions{})
	if err := consumerB.Subscribe(topic, func(_ context.Context, msg *messaging.Message) error {
		lazy.add(msg)
		return nil
	}, messaging.WithGroup(group), messaging.WithAckMode(messaging.AckManual)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	expectFailed(t, start(t, consumerB), messaging.ErrNotAcknowledged)
	if got := lazy.snapshot(); len(got) != 1 || got[0].payload != "6" {
		t.Fatalf("the consumer must stop at the first unacknowledged message, processed %v", payloads(got))
	}

	// 未确认的消息被重新投递。
	send(t, producer, topic, "k", "7")
	again := newCollector()
	consumerC := c.consumer(t, d, ReceiverOptions{})
	if err := consumerC.Subscribe(topic, collectorHandler(again), messaging.WithGroup(group)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrC := start(t, consumerC)
	again.waitFor(t, 2)
	again.assertQuiet(t, 2)
	if err := stop(consumerC); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrC)
	if got := sortedPayloads(again.snapshot()); !slices.Equal(got, []string{"6", "7"}) {
		t.Fatalf("redelivered %v, want [6 7]", got)
	}
}

// testCompetingConsumers 覆盖：同一消费组的多个消费者分摊消息，每条只被处理一次。
func testCompetingConsumers(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	const total = 100
	topic := c.newTopic(t, 6)
	group := c.newGroup()
	producer := c.sender(t, d)

	a, b := newCollector(), newCollector()
	consumerA := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	consumerB := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	if err := consumerA.Subscribe(topic, collectorHandler(a), messaging.WithGroup(group), messaging.WithConcurrency(2)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := consumerB.Subscribe(topic, collectorHandler(b), messaging.WithGroup(group), messaging.WithConcurrency(2)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	errA, errB := start(t, consumerA), start(t, consumerB)

	msgs := make([]*messaging.Message, total)
	for i := range total {
		msgs[i] = messaging.NewMessage([]byte(strconv.Itoa(i)), messaging.WithKey(fmt.Sprintf("key-%d", i%13)))
	}
	if err := producer.SendBatch(context.Background(), topic, msgs); err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	deadline := time.After(consumeTimeout)
	for a.size()+b.size() < total {
		select {
		case <-a.notify:
		case <-b.notify:
		case <-deadline:
			t.Fatalf("timed out: received %d of %d", a.size()+b.size(), total)
		}
	}
	for _, consumer := range []*messaging.Consumer{consumerA, consumerB} {
		if err := stop(consumer); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}
	expectStopped(t, errA)
	expectStopped(t, errB)

	all := append(payloads(a.snapshot()), payloads(b.snapshot())...)
	slices.Sort(all)
	want := numbers(0, total)
	slices.Sort(want) // 与 all 采用同样的字典序
	if !slices.Equal(all, want) {
		t.Fatalf("each message must be processed exactly once: got %d items, %d unique", len(all), len(slices.Compact(all)))
	}
	if a.size() == 0 || b.size() == 0 {
		t.Fatalf("both consumers should receive some messages, got %d and %d", a.size(), b.size())
	}
}

// testGroupsBroadcast 覆盖：不同消费组各自收到全部消息。
func testGroupsBroadcast(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	const total = 40
	topic := c.newTopic(t, 3)
	producer := c.sender(t, d)

	collectors := []*collector{newCollector(), newCollector()}
	errChs := make([]<-chan error, 2)
	for i, col := range collectors {
		consumer := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
		if err := consumer.Subscribe(topic, collectorHandler(col), messaging.WithGroup(c.newGroup()), messaging.WithConcurrency(3)); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		errChs[i] = start(t, consumer)
	}
	msgs := make([]*messaging.Message, total)
	for i := range total {
		msgs[i] = messaging.NewMessage([]byte(strconv.Itoa(i)), messaging.WithKey(strconv.Itoa(i)))
	}
	if err := producer.SendBatch(context.Background(), topic, msgs); err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	for i, col := range collectors {
		col.waitFor(t, total)
		want := numbers(0, total)
		slices.Sort(want)
		if got := sortedPayloads(col.snapshot()); !slices.Equal(got, want) {
			t.Fatalf("group %d received %d unique messages, want all %d: %v", i, len(slices.Compact(got)), total, got)
		}
	}
}

// testInterruptedHandler 覆盖：handler 在处理中被停止信号打断时，这条消息不会被提交，重启后重新投递。
func testInterruptedHandler(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	topic := c.newTopic(t, 1)
	group := c.newGroup()
	producer := c.sender(t, d)
	sendAll(t, producer, topic, "k", "m1", "m2", "m3")

	started := make(chan struct{}, 1)
	var sawCancel error
	consumer := c.consumer(t, d, ReceiverOptions{DrainTimeout: time.Second, FromEarliest: true})
	err := consumer.Subscribe(topic, func(ctx context.Context, _ *messaging.Message) error {
		started <- struct{}{}
		<-ctx.Done() // 一直处理到被强制中断
		sawCancel = ctx.Err()
		return ctx.Err()
	}, messaging.WithGroup(group))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErr := start(t, consumer)
	select {
	case <-started:
	case <-time.After(consumeTimeout):
		t.Fatalf("timed out waiting for the first message")
	}

	// 停止：handler 在 DrainTimeout（1s）后被取消，Start 返回错误。
	if err := stop(consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case err := <-startErr:
		if err == nil {
			t.Fatalf("Start = nil, want an error for the interrupted handler")
		}
	case <-time.After(consumeTimeout):
		t.Fatalf("Start did not return")
	}
	if !errors.Is(sawCancel, context.Canceled) {
		t.Fatalf("handler ctx was not cancelled: %v", sawCancel)
	}

	// 被中断的消息没有被提交：重启后重新投递，三条消息全部处理成功。
	again := newCollector()
	consumerB := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	if err := consumerB.Subscribe(topic, collectorHandler(again), messaging.WithGroup(group)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErrB := start(t, consumerB)
	again.waitFor(t, 3)
	again.assertQuiet(t, 3)
	if err := stop(consumerB); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErrB)
	if got := sortedPayloads(again.snapshot()); !slices.Equal(got, []string{"m1", "m2", "m3"}) {
		t.Fatalf("redelivered %v, want [m1 m2 m3]", got)
	}
}

// sendLatencyLimit 是单条同步发送允许的最长耗时。broker 确认一条消息通常只要几毫秒；
// 取 500ms 是给慢机器留余量，同时远小于攒批超时的量级（1s）。
const sendLatencyLimit = 500 * time.Millisecond

// testSingleSendReturnsPromptly 覆盖：逐条同步发送不应为攒批而等待。
//
// kafka-go 的 Writer 只有在攒满一批（100 条）或 BatchTimeout 到期时才发送，而它自身的默认值是 1s，
// 会让每次不足一批的发送都阻塞近 1 秒——与 broker 无关。驱动必须把这个等待降到毫秒级。
func testSingleSendReturnsPromptly(t *testing.T, e *env, d Driver) {
	c := newCluster(t, e)
	topic := c.newTopic(t, 1)
	producer := c.sender(t, d)

	// 预热：建立连接、拉取元数据，不计入耗时。
	send(t, producer, topic, "k", "warm")
	for i := range 5 {
		start := time.Now()
		send(t, producer, topic, "k", strconv.Itoa(i))
		if elapsed := time.Since(start); elapsed > sendLatencyLimit {
			t.Fatalf("single Send took %v (message %d), want under %v: the driver is waiting for a batch timeout",
				elapsed, i, sendLatencyLimit)
		}
	}
}

// testLag 覆盖：消费滞后量等于高水位减已提交位移。
func testLag(t *testing.T, e *env, d Driver) {
	if d.Lag == nil {
		t.Skipf("driver does not report lag")
	}
	c := newCluster(t, e)
	lagScenario(t, c, d, c.newTopic(t, 3), SenderOptions{}, ReceiverOptions{FromEarliest: true}, c.newGroup())
}

// testLagWithMapping 覆盖：按逻辑名查询滞后量，物理 topic 与消费组取自 Receiver 的配置。
func testLagWithMapping(t *testing.T, e *env, d Driver) {
	if d.Lag == nil {
		t.Skipf("driver does not report lag")
	}
	c := newCluster(t, e)
	topic := c.newTopic(t, 3)
	const logical = "orders"
	lagScenario(t, c, d, topic,
		SenderOptions{LogicalTopic: logical, PhysicalTopic: topic},
		ReceiverOptions{FromEarliest: true, LogicalTopic: logical, PhysicalTopic: topic, ExplicitGroup: c.newGroup()},
		"")
}

// lagScenario 验证 destination 上的消费滞后量：消费组追平后为 0，积压多少条就报多少条，
// 从未提交过位移的消费组报"未提交"而不是满额积压，不存在的 topic 报错。
//
// 滞后量是监控面最依赖的数字，而"未提交"与"积压全部消息"在 broker 看来都是没有已提交位移，
// 必须由驱动区分开：前者取决于消费组从哪里开始消费，驱动无从得知。
//
// group 是查询滞后量时传给驱动的消费组名，已配置在 ropts 里时传空。
func lagScenario(t *testing.T, c *cluster, d Driver, topic string, sopts SenderOptions, ropts ReceiverOptions, group string) {
	t.Helper()
	destination := topic
	if sopts.LogicalTopic != "" {
		destination = sopts.LogicalTopic
	}
	producer := c.sender(t, d, sopts)
	query, err := d.NewReceiver(c.brokers, c.logger, ropts)
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}
	// plain 是不做任何映射的 Receiver，用来查询别的消费组与不存在的 topic。
	plain, err := d.NewReceiver(c.brokers, c.logger, ReceiverOptions{})
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}
	lagOf := func(receiver messaging.Receiver, destination, group string) map[int32]int64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		lags, err := d.Lag(ctx, receiver, destination, group)
		if err != nil {
			t.Fatalf("Lag(%q, %q): %v", destination, group, err)
		}
		return lags
	}

	// 每个 Key 一条消息：同样的 Key 始终落在同一个分区，第二批因此可以按 Key 推算每个分区的积压。
	const keys = 60
	batch := func() []*messaging.Message {
		msgs := make([]*messaging.Message, keys)
		for i := range msgs {
			key := fmt.Sprintf("key-%02d", i)
			msgs[i] = messaging.NewMessage([]byte(key), messaging.WithKey(key))
		}
		return msgs
	}
	consumeAll := func(want int) []item {
		t.Helper()
		got := newCollector()
		consumer := c.consumer(t, d, ropts)
		var opts []messaging.SubscribeOption
		if group != "" {
			opts = append(opts, messaging.WithGroup(group))
		}
		if err := consumer.Subscribe(destination, collectorHandler(got), opts...); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		startErr := start(t, consumer)
		got.waitFor(t, want)
		if err := stop(consumer); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		expectStopped(t, startErr)
		return got.snapshot()
	}

	// 第一批：全部消费并提交后消费组追平，滞后量全为 0。
	if err := producer.SendBatch(context.Background(), destination, batch()); err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	partitionOf := map[string]int32{}
	for _, it := range consumeAll(keys) {
		partition, ok := d.Partition(it.msg)
		if !ok {
			t.Fatalf("partition metadata is missing: %v", it.msg.Metadata)
		}
		partitionOf[it.key] = partition
	}
	caughtUp := make(map[int32]int64, len(partitionOf))
	for _, partition := range partitionOf {
		caughtUp[partition] = 0
	}
	assertLag(t, lagOf(query, destination, group), caughtUp)

	// 第二批：没有消费者在跑，每个分区的滞后量等于落到它上面的新消息数。
	if err := producer.SendBatch(context.Background(), destination, batch()); err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	backlog := make(map[int32]int64, len(caughtUp))
	for _, partition := range partitionOf {
		backlog[partition]++
	}
	assertLag(t, lagOf(query, destination, group), backlog)

	// 追上第二批之后重新归零。
	consumeAll(keys)
	assertLag(t, lagOf(query, destination, group), caughtUp)

	// 从未提交过位移的消费组：每个分区一项，值都是负数。
	uncommitted := lagOf(plain, topic, c.newGroup())
	if len(uncommitted) != len(caughtUp) {
		t.Fatalf("a group that never committed got %d partitions (%v), want %d", len(uncommitted), uncommitted, len(caughtUp))
	}
	for partition, lag := range uncommitted {
		if lag >= 0 {
			t.Errorf("a group that never committed lags by %d on partition %d, want a negative value", lag, partition)
		}
	}

	// 不存在的 topic 必须报错，不能悄悄返回空结果。
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if lags, err := d.Lag(ctx, plain, uniqueName("lag-missing"), c.newGroup()); err == nil {
		t.Fatalf("Lag of a missing topic = %v, want an error", lags)
	}
}

// assertLag 断言每个分区恰好一项，且滞后量与 want 逐分区相等。
func assertLag(t *testing.T, got, want map[int32]int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("Lag returned %d partitions (%v), want %d", len(got), got, len(want))
	}
	for partition, lag := range got {
		if lag != want[partition] {
			t.Errorf("partition %d lags by %d, want %d", partition, lag, want[partition])
		}
	}
}

// testCustomPartitioner 覆盖：通过配置替换分区算法后，有 Key 的消息按新算法落分区。
//
// 换分区算法通常是为了与旧系统保持一致。算法一旦没有真正生效，同一个 Key 的消息会分散到不同分区、
// 失去顺序，而且没有任何报错，所以内置算法与函数分区器两种写法都要逐 Key 核对。
func testCustomPartitioner(t *testing.T, e *env, d Driver) {
	if d.PartitionOf == nil {
		t.Skipf("driver does not expose its partitioner")
	}
	c := newCluster(t, e)
	const partitions, keys, perKey = 4, 40, 3
	topic := c.newTopic(t, partitions)
	got := newCollector()
	consumer := c.consumer(t, d, ReceiverOptions{FromEarliest: true})
	if err := consumer.Subscribe(topic, collectorHandler(got), messaging.WithGroup(c.newGroup())); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startErr := start(t, consumer)

	for _, kind := range []CustomPartitioner{BuiltinPartitioner, FuncPartitioner} {
		producer := c.sender(t, d, SenderOptions{Partitioner: kind})
		msgs := make([]*messaging.Message, 0, keys*perKey)
		for seq := range perKey {
			for k := range keys {
				key := fmt.Sprintf("key-%02d", k)
				msgs = append(msgs, messaging.NewMessage([]byte(fmt.Sprintf("%d-%02d-%d", kind, k, seq)), messaging.WithKey(key)))
			}
		}
		if err := producer.SendBatch(context.Background(), topic, msgs); err != nil {
			t.Fatalf("SendBatch with partitioner %d: %v", kind, err)
		}
	}

	got.waitFor(t, 2*keys*perKey)
	if err := stop(consumer); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	expectStopped(t, startErr)

	used := map[int32]bool{}
	for _, it := range got.snapshot() {
		partition, ok := d.Partition(it.msg)
		if !ok {
			t.Fatalf("partition metadata is missing: %v", it.msg.Metadata)
		}
		// 带序号的前缀区分两种写法：payload 形如 "<算法>-<Key 序号>-<轮次>"。
		var kind CustomPartitioner
		if _, err := fmt.Sscanf(it.payload, "%d-", &kind); err != nil {
			t.Fatalf("payload %q: %v", it.payload, err)
		}
		if want := int32(d.PartitionOf(it.key, partitions)); partition != want {
			t.Errorf("partitioner %d: key %s landed on partition %d, want %d", kind, it.key, partition, want)
		}
		used[partition] = true
	}
	if len(used) < 2 {
		t.Fatalf("keys should spread over several partitions, got %v", used)
	}
}
