// Package loop 实现基于拉取的引擎（Kafka 的两个驱动）共用的消费循环：
//
//	拉取记录 → 按 Key 分槽并发处理 → 追踪每个分区"连续已处理"的位移前缀 → 串行提交。
//
// 把这部分逻辑集中在这里，是为了让最棘手的并发与顺序问题只实现一次、测试一次，
// 两个 Kafka 驱动因此具有严格一致的行为；驱动层只剩"拉取 / 提交 / 记录映射"三件事。
package loop

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxland/messaging-go"
)

// Record 是引擎产出的一条待处理记录。
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	// Epoch 是记录的 leader epoch；引擎不提供时为 -1。
	Epoch   int32
	Message *messaging.Message
}

// Pump 由引擎实现：在当前 goroutine 中持续拉取记录并逐条调用 dispatch。
//
// dispatch 返回 false 表示消费循环正在停止，Pump 应立即返回 nil。
// ctx 被取消时 Pump 必须返回 nil；返回非 nil error 表示引擎遇到无法恢复的错误。
// 同一分区的记录必须按拉取顺序依次调用 dispatch。
type Pump func(ctx context.Context, dispatch func(Record) bool) error

// Options 配置消费循环。
type Options struct {
	// Concurrency 是并发处理数，小于等于 1 表示串行。
	//
	// 并发时按消息 Key 哈希分配到固定 worker：相同 Key 保持顺序，不同 Key 之间不保证
	// 顺序；没有 Key 的消息轮询分配。提交始终只推进"连续已处理前缀"，不会丢消息。
	Concurrency int
	// Commit 提交位移，必填。
	Commit CommitFunc
	// Logger 日志，默认 slog.Default()。
	Logger *slog.Logger
	// DrainTimeout 是停止时等待在途 handler 的最长时间，默认 30s。
	DrainTimeout time.Duration
	// CommitInterval 是位移提交的周期。0（默认）表示每当分区的连续已处理前缀推进时
	// 立即串行提交；大于 0 时按固定周期批量提交（停止时 Flush 仍立即提交全部剩余位移）。
	CommitInterval time.Duration
	// CommitTimeout 是停止时最后一次提交的超时时间，默认 10s。
	CommitTimeout time.Duration
	// RetryInterval 是提交失败后的重试间隔，默认 1s。
	RetryInterval time.Duration
	// MaxCommitFailures 是连续提交失败多少次后放弃这批位移，默认 5。
	MaxCommitFailures int
}

const (
	defaultDrainTimeout      = 30 * time.Second
	defaultCommitTimeout     = 10 * time.Second
	defaultRetryInterval     = time.Second
	defaultMaxCommitFailures = 5

	// slotQueueSize 是每个 worker 的排队长度：正在处理一条 + 排队一条。
	// 排队的记录尚未开始处理，停止时会被直接丢弃（未提交，之后重新投递）。
	slotQueueSize = 1
)

func (o Options) withDefaults() Options {
	if o.Concurrency < 1 {
		o.Concurrency = 1
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.DrainTimeout <= 0 {
		o.DrainTimeout = defaultDrainTimeout
	}
	if o.CommitTimeout <= 0 {
		o.CommitTimeout = defaultCommitTimeout
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = defaultRetryInterval
	}
	if o.MaxCommitFailures <= 0 {
		o.MaxCommitFailures = defaultMaxCommitFailures
	}
	return o
}

// ErrDrainTimeout 会在停止时等待在途 handler 超时的情况下作为返回错误的一部分出现。
var ErrDrainTimeout = errors.New("messaging: timed out waiting for in-flight message handlers")

// Run 运行消费循环直到 pump 返回（ctx 取消、被要求停止或引擎出错）。
//
// handler 返回 error 会让循环停止：该消息及其之后的消息都不会被提交，Run 返回这个错误。
// 正常停止返回 nil。返回前会等待在途的 handler 执行完（最长 DrainTimeout）并提交已处理的位移。
//
// 一条记录只有在 handler 调用 Message.Ack 之后才算处理完成并最终提交。messaging.Consumer
// 包装后的 handler 在返回 nil 时会自动 Ack；直接使用本包时需要由 handler 自己负责。
func Run(ctx context.Context, handler messaging.HandlerFunc, pump Pump, opts Options) error {
	o := opts.withDefaults()
	if o.Commit == nil {
		return errors.New("messaging: loop.Options.Commit is required")
	}
	if o.CommitInterval < 0 {
		return fmt.Errorf("messaging: loop.Options.CommitInterval must not be negative, got %s", o.CommitInterval)
	}

	stopCtx, stop := context.WithCancel(ctx)
	defer stop()

	// handler 使用去掉取消信号的 ctx：停止时不打断正在处理的消息，
	// 只在等待超时后（见下）才取消它强制中断。
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()

	tracker := NewTracker()
	committer := NewCommitter(tracker, o.Commit, o.Logger, o.CommitInterval, o.RetryInterval, o.MaxCommitFailures)
	go committer.Run(stopCtx)
	defer committer.Stop()

	l := &loop{
		tracker:    tracker,
		committer:  committer,
		handler:    handler,
		handlerCtx: handlerCtx,
		stopCtx:    stopCtx,
		stop:       stop,
	}
	slots := make([]chan *Record, o.Concurrency)
	l.slots = slots

	var wg sync.WaitGroup
	for i := range slots {
		slots[i] = make(chan *Record, slotQueueSize)
		wg.Add(1)
		go func(ch <-chan *Record) {
			defer wg.Done()
			l.worker(ch)
		}(slots[i])
	}

	// 拉取循环运行在当前 goroutine：它返回后不再有新的派发。
	pumpErr := pump(stopCtx, l.dispatch)
	stop()
	for _, ch := range slots {
		close(ch)
	}

	drained := make(chan struct{})
	go func() {
		wg.Wait()
		close(drained)
	}()
	var drainErr error
	select {
	case <-drained:
	case <-time.After(o.DrainTimeout):
		// 等待超时：取消 handler 的 ctx 强制中断仍在运行的处理。
		drainErr = fmt.Errorf("%w after %s", ErrDrainTimeout, o.DrainTimeout)
		cancelHandlers()
		<-drained
	}

	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), o.CommitTimeout)
	defer cancel()
	flushErr := committer.Flush(flushCtx)

	return errors.Join(l.fatalErr, drainErr, pumpErr, flushErr)
}

// loop 保存一次 Run 的运行时状态。
type loop struct {
	tracker    *Tracker
	committer  *Committer
	handler    messaging.HandlerFunc
	handlerCtx context.Context
	stopCtx    context.Context
	stop       context.CancelFunc
	slots      []chan *Record

	once     sync.Once
	fatalErr error
	rr       atomic.Uint64 // 没有 Key 的消息的轮询计数
}

// dispatch 由 pump 调用：登记记录、绑定确认句柄并投递到对应的 worker。返回 false 表示正在停止。
func (l *loop) dispatch(rec Record) bool {
	if l.stopCtx.Err() != nil {
		return false
	}
	entry := l.tracker.Dispatch(rec.Topic, rec.Partition, rec.Offset, rec.Epoch)
	rec.Message.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error {
		if l.tracker.Done(entry) {
			l.committer.Notify()
		}
		return nil
	}))

	r := &rec
	select {
	case l.slots[l.slotFor(r.Message.Key)] <- r:
		return true
	case <-l.stopCtx.Done():
		return false
	}
}

// slotFor 为消息挑选 worker：有 Key 时按 Key 哈希，保证相同 Key 落到同一个 worker；否则轮询。
func (l *loop) slotFor(key string) int {
	n := uint32(len(l.slots))
	if key == "" {
		return int(uint32(l.rr.Add(1)) % n)
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % n)
}

func (l *loop) worker(ch <-chan *Record) {
	for rec := range ch {
		// 停止过程中，尚未开始处理的记录直接丢弃：它们未提交，之后会重新投递。
		if l.stopCtx.Err() != nil {
			continue
		}
		if err := l.handler(l.handlerCtx, rec.Message); err != nil {
			l.fail(fmt.Errorf("handle %s/%d@%d: %w", rec.Topic, rec.Partition, rec.Offset, err))
		}
	}
}

// fail 记录首个致命错误并停止派发。
func (l *loop) fail(err error) {
	l.once.Do(func() {
		l.fatalErr = err
		l.stop()
	})
}
