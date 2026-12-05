package loop

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxland/messaging-go"
)

const (
	topic  = "orders"
	partID = int32(0)
)

var (
	errBoom = errors.New("boom")
	errPok  = errors.New("pump failed")
	errKaf  = errors.New("broker unavailable")
)

// rec 构造一条记录，消息体形如 "orders/<partition>@<offset>"。
func rec(partition int32, offset int64, key string) Record {
	return Record{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Epoch:     -1,
		Message:   messaging.NewMessage([]byte(fmt.Sprintf("%s/%d@%d", topic, partition, offset)), messaging.WithKey(key)),
	}
}

// parseOffset 从消息体解析出位移。
func parseOffset(m *messaging.Message) int64 {
	parts := strings.Split(string(m.Payload), "@")
	offset, _ := strconv.ParseInt(parts[len(parts)-1], 10, 64)
	return offset
}

// autoAck 模拟 messaging.Consumer 的自动确认协议：handler 成功返回后 Ack。
// 直接使用 loop.Run 时需要由 handler 负责 Ack。
func autoAck(h messaging.HandlerFunc) messaging.HandlerFunc {
	return func(ctx context.Context, m *messaging.Message) error {
		if err := h(ctx, m); err != nil {
			return err
		}
		return m.Ack(ctx)
	}
}

// pumpFrom 依次派发给定的记录，然后阻塞到 ctx 取消。
func pumpFrom(records ...Record) Pump {
	return func(ctx context.Context, dispatch func(Record) bool) error {
		for _, r := range records {
			if ctx.Err() != nil || !dispatch(r) {
				return nil
			}
		}
		<-ctx.Done()
		return nil
	}
}

// pumpRecords 生成同一分区内 n 条记录。
func pumpRecords(n int, key string) Pump {
	recordings := make([]Record, 0, n)
	for i := range int64(n) {
		recordings = append(recordings, rec(partID, i, key))
	}
	return pumpFrom(recordings...)
}

// slotOf 与 loop.slotFor 使用相同的哈希。
func slotOf(key string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(n))
}

// keysInDistinctSlots 挑选 n 个哈希到不同 slot 的 Key。
func keysInDistinctSlots(n int) []string {
	used := map[int]bool{}
	var keys []string
	for i := 0; len(keys) < n; i++ {
		key := fmt.Sprintf("key-%d", i)
		if slot := slotOf(key, n); !used[slot] {
			used[slot] = true
			keys = append(keys, key)
		}
	}
	return keys
}

// commitLog 记录每次成功提交的位移，并可让前 N 次调用失败。
type commitLog struct {
	mu        sync.Mutex
	attempts  int
	failFirst int
	calls     []Offsets
}

func (c *commitLog) fn(_ context.Context, offsets Offsets) (Offsets, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempts++
	if c.attempts <= c.failFirst {
		return offsets, errKaf
	}
	c.calls = append(c.calls, cloneOffsets(offsets))
	return nil, nil
}

// committed 合并全部成功提交，得到 orders 各分区最终提交到的位置。
func (c *commitLog) committed() map[int32]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[int32]int64{}
	for _, call := range c.calls {
		for partition, offset := range call[topic] {
			if offset.Next > out[partition] {
				out[partition] = offset.Next
			}
		}
	}
	return out
}

func (c *commitLog) snapshot() (attempts, successes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attempts, len(c.calls)
}

// harness 运行一次消费循环并收集结果。
type harness struct {
	cancel  context.CancelFunc
	errCh   chan error
	commits *commitLog
	logs    *lockedBuffer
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

// start 在后台运行消费循环；tune 可调整选项，failFirst 让前 failFirst 次提交失败。
func start(t *testing.T, handler messaging.HandlerFunc, pump Pump, tune func(*Options), failFirst int) *harness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := &harness{
		cancel:  cancel,
		errCh:   make(chan error, 1),
		commits: &commitLog{failFirst: failFirst},
		logs:    &lockedBuffer{},
	}
	opts := Options{
		Commit:            h.commits.fn,
		Logger:            slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		RetryInterval:     10 * time.Millisecond,
		MaxCommitFailures: 3,
	}
	if tune != nil {
		tune(&opts)
	}
	go func() { h.errCh <- Run(ctx, autoAck(handler), pump, opts) }()
	return h
}

// stop 取消 ctx 并等待 Run 返回。
func (h *harness) stop(t *testing.T) error {
	t.Helper()
	h.cancel()
	return h.wait(t)
}

// runFor 让循环运行 d 后再停止。
func (h *harness) runFor(t *testing.T, d time.Duration) error {
	t.Helper()
	time.Sleep(d)
	return h.stop(t)
}

// wait 等待 Run 返回。
func (h *harness) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-h.errCh:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for the consume loop to return")
		return nil
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func receive(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for a signal")
	}
}

func TestRunSequentialCommitsInOrder(t *testing.T) {
	var mu sync.Mutex
	var processed []int64
	h := start(t, func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		processed = append(processed, parseOffset(m))
		mu.Unlock()
		return nil
	}, pumpRecords(10, "k"), nil, 0)
	eventually(t, "all records to be processed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(processed) == 10
	})
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if got := fmt.Sprint(processed); got != "[0 1 2 3 4 5 6 7 8 9]" {
		t.Fatalf("processed out of order: %s", got)
	}
	if next := h.commits.committed()[partID]; next != 10 {
		t.Fatalf("committed next offset = %d, want 10", next)
	}
}

func TestRunConcurrentKeysStayOrdered(t *testing.T) {
	// 两个 Key 落到不同的 worker：a 的第一条卡住时，b 仍能继续被处理。
	keys := keysInDistinctSlots(4)
	a, b := keys[0], keys[1]
	layout := []struct {
		key    string
		offset int64
	}{{a, 0}, {b, 1}, {b, 2}, {a, 3}, {b, 4}, {b, 5}, {a, 6}, {b, 7}, {b, 8}, {b, 9}, {a, 10}}
	records := make([]Record, 0, len(layout))
	want := map[string][]int64{}
	for _, l := range layout {
		records = append(records, rec(partID, l.offset, l.key))
		want[l.key] = append(want[l.key], l.offset)
	}

	release := make(chan struct{})
	var mu sync.Mutex
	order := map[string][]int64{}
	count := func(key string) int {
		mu.Lock()
		defer mu.Unlock()
		return len(order[key])
	}
	h := start(t, func(_ context.Context, m *messaging.Message) error {
		if m.Key == a && parseOffset(m) == 0 {
			<-release
		}
		mu.Lock()
		order[m.Key] = append(order[m.Key], parseOffset(m))
		mu.Unlock()
		return nil
	}, pumpFrom(records...), func(o *Options) { o.Concurrency = 4 }, 0)

	// a0 卡住期间，b 的消息照常处理；a 的其它消息排在 a0 之后，不会被处理。
	eventually(t, "b records to be processed while a is blocked", func() bool { return count(b) == 4 })
	if count(a) != 0 || count(b) != 4 {
		t.Fatalf("while a0 is blocked: a=%d b=%d, want a=0 b=4", count(a), count(b))
	}
	close(release)
	eventually(t, "all records to be processed", func() bool { return count(a)+count(b) == len(layout) })
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if next := h.commits.committed()[partID]; next != int64(len(layout)) {
		t.Fatalf("committed next offset = %d, want %d", next, len(layout))
	}
	for _, key := range []string{a, b} {
		if fmt.Sprint(order[key]) != fmt.Sprint(want[key]) {
			t.Fatalf("key %s processed out of order: got %v, want %v", key, order[key], want[key])
		}
	}
}

func TestRunCommitsOnlyContiguousPrefix(t *testing.T) {
	// 三条记录落在三个不同的 worker：offset 0 卡住时，1 和 2 很快完成。
	keys := keysInDistinctSlots(3)
	release := make(chan struct{})
	h := start(t, func(_ context.Context, m *messaging.Message) error {
		if parseOffset(m) == 0 {
			<-release
		}
		return nil
	}, pumpFrom(rec(partID, 0, keys[0]), rec(partID, 1, keys[1]), rec(partID, 2, keys[2])),
		func(o *Options) { o.Concurrency = 3 }, 0)

	// 1 和 2 完成后也不能提交：offset 0 尚未处理，提交会越过它。
	time.Sleep(100 * time.Millisecond)
	if attempts, successes := h.commits.snapshot(); attempts != 0 || successes != 0 {
		t.Fatalf("expected no commit while offset 0 is pending, got attempts=%d successes=%d", attempts, successes)
	}
	close(release)
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if next := h.commits.committed()[partID]; next != 3 {
		t.Fatalf("committed next offset = %d, want 3", next)
	}
}

func TestRunHandlerErrorStopsWithoutCommittingFailedRecord(t *testing.T) {
	var mu sync.Mutex
	var processed []int64
	h := start(t, func(_ context.Context, m *messaging.Message) error {
		offset := parseOffset(m)
		mu.Lock()
		processed = append(processed, offset)
		mu.Unlock()
		if offset == 1 {
			return errBoom
		}
		return nil
	}, pumpRecords(5, "k"), nil, 0)

	err := h.wait(t)
	if !errors.Is(err, errBoom) || !strings.Contains(err.Error(), "orders/0@1") {
		t.Fatalf("Run = %v, want errBoom annotated with the record position", err)
	}
	mu.Lock()
	got := fmt.Sprint(processed)
	mu.Unlock()
	if got != "[0 1]" {
		t.Fatalf("processed = %s, want [0 1]", got)
	}
	if next := h.commits.committed()[partID]; next != 1 {
		t.Fatalf("committed next offset = %d, want 1 (the failed record must not be committed)", next)
	}
}

func TestRunCancelWaitsForInFlightHandler(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var handlerCtxErr error
	h := start(t, func(ctx context.Context, _ *messaging.Message) error {
		close(started)
		<-release
		handlerCtxErr = ctx.Err()
		return nil
	}, pumpRecords(1, "k"), nil, 0)

	receive(t, started)
	h.cancel()
	// 取消之后 handler 的 ctx 仍然有效，直到它处理完。
	close(release)
	if err := h.wait(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if handlerCtxErr != nil {
		t.Fatalf("in-flight handler must not see a cancelled ctx, got %v", handlerCtxErr)
	}
	if next := h.commits.committed()[partID]; next != 1 {
		t.Fatalf("committed next offset = %d, want 1", next)
	}
}

func TestRunDrainTimeoutCancelsHandlers(t *testing.T) {
	started := make(chan struct{})
	var sawCancel error
	h := start(t, func(ctx context.Context, _ *messaging.Message) error {
		close(started)
		<-ctx.Done()
		sawCancel = ctx.Err()
		return nil
	}, pumpRecords(1, "k"), func(o *Options) { o.DrainTimeout = 50 * time.Millisecond }, 0)

	receive(t, started)
	err := h.stop(t)
	if !errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("Run = %v, want ErrDrainTimeout", err)
	}
	if !errors.Is(sawCancel, context.Canceled) {
		t.Fatalf("handler ctx must be cancelled after the drain timeout, got %v", sawCancel)
	}
}

func TestRunDropsQueuedRecordsOnStop(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var processed []int64
	h := start(t, func(_ context.Context, m *messaging.Message) error {
		offset := parseOffset(m)
		if offset == 0 {
			close(started)
			<-release
		}
		mu.Lock()
		processed = append(processed, offset)
		mu.Unlock()
		return nil
	}, pumpRecords(3, "k"), nil, 0)

	// worker 正在处理 0、队列里排着 1、pump 卡在派发 2：此时停止。
	receive(t, started)
	h.cancel()
	close(release)
	if err := h.wait(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if next := h.commits.committed()[partID]; next != 1 {
		t.Fatalf("committed next offset = %d, want 1", next)
	}
	mu.Lock()
	got := fmt.Sprint(processed)
	mu.Unlock()
	if got != "[0]" {
		t.Fatalf("queued records must be dropped on stop, processed = %s", got)
	}
}

func TestRunRetriesFailedCommits(t *testing.T) {
	h := start(t, func(context.Context, *messaging.Message) error { return nil }, pumpRecords(10, "k"), nil, 2)

	if err := h.runFor(t, 100*time.Millisecond); err != nil {
		t.Fatalf("Run = %v, want nil (the final flush must succeed)", err)
	}
	if next := h.commits.committed()[partID]; next != 10 {
		t.Fatalf("committed next offset = %d, want 10", next)
	}
	if attempts, _ := h.commits.snapshot(); attempts < 3 {
		t.Fatalf("expected retries, attempts = %d", attempts)
	}
	if !strings.Contains(h.logs.String(), "will retry") {
		t.Fatalf("failed commits must be logged")
	}
}

func TestRunDropsOffsetsAfterRepeatedCommitFailures(t *testing.T) {
	// 前 3 次提交失败：达到上限后放弃这批位移。之后仍在到来的记录照常提交。
	h := start(t, func(context.Context, *messaging.Message) error { return nil }, slowPump(10, 30*time.Millisecond), nil, 3)

	if err := h.runFor(t, 600*time.Millisecond); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if !strings.Contains(h.logs.String(), "dropping uncommitted offsets") {
		t.Fatalf("expected the pending offsets to be dropped after repeated failures")
	}
	// 放弃之后继续处理的记录最终仍被提交。
	if next := h.commits.committed()[partID]; next != 10 {
		t.Fatalf("committed next offset = %d, want 10", next)
	}
}

func TestRunReturnsCommitErrorWhenCommitsKeepFailing(t *testing.T) {
	// 放弃阈值设得很大：整轮测试期间都不会放弃，最后一次提交仍然失败。
	h := start(t, func(context.Context, *messaging.Message) error { return nil }, pumpRecords(3, "k"),
		func(o *Options) { o.MaxCommitFailures = 1 << 30 }, 1<<30)

	if err := h.runFor(t, 100*time.Millisecond); !errors.Is(err, errKaf) {
		t.Fatalf("Run = %v, want the commit error", err)
	}
}

func TestRunPropagatesPumpError(t *testing.T) {
	pump := func(ctx context.Context, dispatch func(Record) bool) error {
		for i := range int64(2) {
			if !dispatch(rec(partID, i, "k")) {
				return nil
			}
		}
		<-ctx.Done()
		return errPok
	}
	h := start(t, func(context.Context, *messaging.Message) error { return nil }, pump, nil, 0)

	// 等两条记录都处理并提交后再停止：pump 在 ctx 取消后才返回错误。
	eventually(t, "both records to be committed", func() bool { return h.commits.committed()[partID] == 2 })
	if err := h.stop(t); !errors.Is(err, errPok) {
		t.Fatalf("Run = %v, want %v", err, errPok)
	}
}

// slowPump 每隔 interval 派发一条记录，共 n 条。
func slowPump(n int, interval time.Duration) Pump {
	return func(ctx context.Context, dispatch func(Record) bool) error {
		for i := range int64(n) {
			if !dispatch(rec(partID, i, "k")) {
				return nil
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(interval):
			}
		}
		<-ctx.Done()
		return nil
	}
}

func TestRunManualAckCommitsBeforeHandlerReturns(t *testing.T) {
	acked, release := make(chan struct{}), make(chan struct{})
	h := start(t, func(ctx context.Context, m *messaging.Message) error {
		if err := m.Ack(ctx); err != nil {
			return err
		}
		close(acked)
		<-release // handler 尚未返回：仅凭 Ack 就应触发提交
		return nil
	}, pumpRecords(1, "k"), nil, 0)

	receive(t, acked)
	eventually(t, "the acknowledged offset to be committed", func() bool { return h.commits.committed()[partID] == 1 })
	close(release)
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

func TestRunDefaultsToSequentialProcessing(t *testing.T) {
	var mu sync.Mutex
	var active, maxActive int
	h := start(t, func(context.Context, *messaging.Message) error {
		mu.Lock()
		active++
		maxActive = max(maxActive, active)
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	}, pumpRecords(20, ""), func(o *Options) { o.Concurrency = 0 }, 0)

	eventually(t, "all records to be committed", func() bool { return h.commits.committed()[partID] == 20 })
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	mu.Lock()
	got := maxActive
	mu.Unlock()
	if got != 1 {
		t.Fatalf("max concurrent handlers = %d, want 1", got)
	}
}

func TestRunRequiresCommitFunc(t *testing.T) {
	err := Run(context.Background(), func(context.Context, *messaging.Message) error { return nil }, pumpFrom(), Options{})
	if err == nil || !strings.Contains(err.Error(), "Commit is required") {
		t.Fatalf("Run without a commit function = %v", err)
	}
}

func TestSlotFor(t *testing.T) {
	l := &loop{slots: make([]chan *Record, 4)}

	if l.slotFor("same-key") != l.slotFor("same-key") {
		t.Fatalf("the same key must always map to the same slot")
	}
	seen := map[int]bool{}
	for i := range 200 {
		seen[slotOf(fmt.Sprintf("key-%d", i), 4)] = true
	}
	if len(seen) != 4 {
		t.Fatalf("keys should spread across all 4 slots, got %d", len(seen))
	}

	// 没有 Key 的消息轮询分配：覆盖全部 slot，且相邻两次不同。
	seen = map[int]bool{}
	prev := -1
	for range 8 {
		slot := l.slotFor("")
		if slot == prev {
			t.Fatalf("round robin must not repeat a slot, got %d twice", slot)
		}
		prev = slot
		seen[slot] = true
	}
	if len(seen) != 4 {
		t.Fatalf("round robin should cover all 4 slots, got %d", len(seen))
	}
}

func TestTrackerContiguousPrefix(t *testing.T) {
	tr := NewTracker()
	e0 := tr.Dispatch(topic, partID, 0, -1)
	e1 := tr.Dispatch(topic, partID, 1, -1)
	e2 := tr.Dispatch(topic, partID, 2, 7)

	if tr.Done(e1) || tr.Done(e2) {
		t.Fatalf("no offset can be committed while an earlier record is pending")
	}
	if pending := tr.TakePending(); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
	if !tr.Done(e0) {
		t.Fatalf("completing the head must advance the prefix")
	}
	pending := tr.TakePending()
	if got := pending[topic][partID]; got != (Offset{Next: 3, Epoch: 7}) {
		t.Fatalf("pending = %+v, want next=3 epoch=7 (taken from the last record)", got)
	}
	if again := tr.TakePending(); len(again) != 0 {
		t.Fatalf("TakePending must clear, got %v", again)
	}
	if tr.Done(e0) {
		t.Fatalf("a second Done must not report progress")
	}
}

func TestTrackerAcrossPartitions(t *testing.T) {
	tr := NewTracker()
	a := tr.Dispatch(topic, 1, 5, -1)
	b := tr.Dispatch("users", 0, 9, -1)
	_ = tr.Done(a)
	_ = tr.Done(b)
	pending := tr.TakePending()
	if pending[topic][1].Next != 6 || pending["users"][0].Next != 10 {
		t.Fatalf("pending = %+v", pending)
	}
}

func TestCommitterSkipsAlreadyCommittedOffsets(t *testing.T) {
	tr := NewTracker()
	var attempts []Offsets
	commit := func(_ context.Context, offsets Offsets) (Offsets, error) {
		attempts = append(attempts, offsets)
		return nil, nil
	}
	c := NewCommitter(tr, commit, discardLogger(), 0, time.Hour, 5)
	c.committed = Offsets{topic: {partID: {Next: 10}}}

	_ = tr.Done(tr.Dispatch(topic, partID, 9, -1))
	if err := c.commitPending(context.Background()); err != nil || len(attempts) != 0 {
		t.Fatalf("offsets at or below the committed position must be skipped, attempts=%v err=%v", attempts, err)
	}
	_ = tr.Done(tr.Dispatch(topic, partID, 10, -1))
	_ = c.commitPending(context.Background())
	if len(attempts) != 1 || attempts[0][topic][partID].Next != 11 {
		t.Fatalf("attempts = %v, want a single commit of next=11", attempts)
	}
}

func TestCommitterRetriesOnlyTheFailedPartitions(t *testing.T) {
	tr := NewTracker()
	e0 := tr.Dispatch(topic, 0, 0, -1)
	e1 := tr.Dispatch(topic, 1, 0, -1)
	_ = tr.Done(e0)
	_ = tr.Done(e1)

	commit := func(_ context.Context, offsets Offsets) (Offsets, error) {
		// 分区 0 提交失败需要重试，分区 1 成功。
		return Offsets{topic: {0: offsets[topic][0]}}, errKaf
	}
	c := NewCommitter(tr, commit, discardLogger(), 0, time.Hour, 5)
	if err := c.commitPending(context.Background()); !errors.Is(err, errKaf) {
		t.Fatalf("commitPending = %v", err)
	}
	if len(c.uncommitted) != 1 || len(c.uncommitted[topic]) != 1 {
		t.Fatalf("only partition 0 should remain uncommitted, got %v", c.uncommitted)
	}
	if c.committed[topic][1].Next != 1 || c.committed[topic][0].Next != 0 {
		t.Fatalf("committed = %v, want partition 1 at next=1 and nothing for partition 0", c.committed)
	}
}

func TestRunCommitIntervalBatchesAndFlushesOnStop(t *testing.T) {
	var mu sync.Mutex
	var processed int
	h := start(t, func(context.Context, *messaging.Message) error {
		mu.Lock()
		processed++
		mu.Unlock()
		return nil
	}, pumpRecords(5, "k"), func(o *Options) {
		o.CommitInterval = 200 * time.Millisecond
		o.RetryInterval = 20 * time.Millisecond
	}, 0)

	eventually(t, "all records to be processed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return processed == 5
	})
	// 周期未到之前不立即提交。
	time.Sleep(50 * time.Millisecond)
	if attempts, _ := h.commits.snapshot(); attempts != 0 {
		t.Fatalf("expected 0 commits before CommitInterval elapses, got %d", attempts)
	}
	// 等周期到期：整批 5 条合并成一次提交。
	eventually(t, "periodic commit to fire", func() bool { return h.commits.committed()[partID] == 5 })
	if _, successes := h.commits.snapshot(); successes != 1 {
		t.Fatalf("expected 1 batched commit, got %d", successes)
	}
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

func TestRunCommitIntervalFlushesPendingBeforeFirstTick(t *testing.T) {
	var mu sync.Mutex
	var processed int
	h := start(t, func(context.Context, *messaging.Message) error {
		mu.Lock()
		processed++
		mu.Unlock()
		return nil
	}, pumpRecords(3, "k"), func(o *Options) {
		// 周期很长，远大于测试耗时：停止时的 Flush 必须提交全部已处理位移。
		o.CommitInterval = time.Hour
	}, 0)

	eventually(t, "all records to be processed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return processed == 3
	})
	if attempts, _ := h.commits.snapshot(); attempts != 0 {
		t.Fatalf("expected 0 commits before stop, got %d", attempts)
	}
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if next := h.commits.committed()[partID]; next != 3 {
		t.Fatalf("committed next offset = %d, want 3", next)
	}
}

func TestRunCommitIntervalRetriesQuicklyAfterFailure(t *testing.T) {
	var mu sync.Mutex
	var processed int
	h := start(t, func(context.Context, *messaging.Message) error {
		mu.Lock()
		processed++
		mu.Unlock()
		return nil
	}, pumpRecords(3, "k"), func(o *Options) {
		o.CommitInterval = 80 * time.Millisecond
		o.RetryInterval = 10 * time.Millisecond
	}, 2)

	eventually(t, "all records to be processed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return processed == 3
	})
	// 第 1 次（80ms）失败，第 2 次（+10ms）失败，第 3 次（+10ms）成功——应远快于 3*80ms。
	eventually(t, "fast retry after periodic commit failure", func() bool { return h.commits.committed()[partID] == 3 })
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

func TestRunRejectsNegativeCommitInterval(t *testing.T) {
	err := Run(context.Background(), func(context.Context, *messaging.Message) error { return nil }, pumpFrom(), Options{
		Commit:         func(context.Context, Offsets) (Offsets, error) { return nil, nil },
		CommitInterval: -time.Second,
	})
	if err == nil {
		t.Fatalf("expected error for negative CommitInterval")
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
