package loop

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// CommitFunc 把一批位移提交到引擎。
//
//   - err == nil：offsets 全部提交成功，或其中无法提交的分区已被引擎明确放弃
//     （例如重平衡后已不属于本消费者的分区，这些消息会被重新投递）；
//   - err != nil：retry 是其中需要重试的部分（可为 nil），其余视为已提交或已被放弃。
//
// 实现不得修改传入的 offsets，也不得在返回后继续持有它。
type CommitFunc func(ctx context.Context, offsets Offsets) (retry Offsets, err error)

// errCommitterStopped 表示提交循环已经退出、无法再提交。
var errCommitterStopped = errors.New("messaging: offset committer is not running")

// Committer 在独立 goroutine 中串行提交位移。
//
// 串行提交有两个作用：保证同一分区的提交位移只增不减（并发提交可能让后发的旧位移
// 覆盖先发的新位移），以及在负载高时自然攒批——一次提交往返期间完成的记录会合并进下一次提交。
// 当 commitInterval > 0 时改为按固定周期批量提交（失败后按 retryInterval 快速重试），
// 停止时的 Flush 依然会立即同步提交全部剩余已确认位移。
type Committer struct {
	tracker        *Tracker
	commit         CommitFunc
	logger         *slog.Logger
	commitInterval time.Duration // 0 表示有推进即提交；>0 表示按周期提交
	retryInterval  time.Duration // 提交失败后的重试间隔
	maxFailures    int           // 连续失败多少次后放弃待提交位移

	wake chan struct{}      // 有新位移待提交（仅 commitInterval == 0 时触发）
	reqs chan *flushRequest // Flush 的同步请求
	stop chan struct{}
	done chan struct{}

	// 以下字段仅由 Run 所在的 goroutine 访问。
	uncommitted Offsets // 已处理、尚未成功提交的位移
	committed   Offsets // 每个分区已成功提交的最大位移（高水位）
	failures    int     // 连续提交失败次数
}

type flushRequest struct {
	ctx   context.Context
	reply chan error
}

// NewCommitter 创建 Committer。调用方需要启动 Run，并在退出前调用 Stop。
func NewCommitter(tracker *Tracker, commit CommitFunc, logger *slog.Logger, commitInterval, retryInterval time.Duration, maxFailures int) *Committer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Committer{
		tracker:        tracker,
		commit:         commit,
		logger:         logger,
		commitInterval: commitInterval,
		retryInterval:  retryInterval,
		maxFailures:    maxFailures,
		wake:           make(chan struct{}, 1),
		reqs:           make(chan *flushRequest),
		stop:           make(chan struct{}),
		done:           make(chan struct{}),
		committed:      Offsets{},
	}
}

// Notify 告知有新的位移待提交，非阻塞；重复调用会合并为一次提交。
// 周期提交模式下（commitInterval > 0）无需立即唤醒，等待周期到期或 Flush 统一提交。
func (c *Committer) Notify() {
	if c.commitInterval > 0 {
		return
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Run 运行提交循环，直到 Stop 被调用。ctx 取消后不再主动提交（由最后的 Flush 负责）。
func (c *Committer) Run(ctx context.Context) {
	defer close(c.done)
	if c.commitInterval > 0 {
		c.runPeriodic(ctx)
		return
	}
	ticker := time.NewTicker(c.retryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.wake:
			c.commitIfActive(ctx)
		case <-ticker.C:
			// 定时重试此前失败的提交。
			c.commitIfActive(ctx)
		case req := <-c.reqs:
			req.reply <- c.commitPending(req.ctx)
		case <-c.stop:
			return
		}
	}
}

// runPeriodic 按 commitInterval 周期提交；若提交失败且有待重试位移，按 retryInterval 快速重试。
func (c *Committer) runPeriodic(ctx context.Context) {
	ticker := time.NewTicker(c.commitInterval)
	defer ticker.Stop()

	var retryTimer *time.Timer
	var retryCh <-chan time.Time
	stopRetry := func() {
		if retryTimer != nil {
			retryTimer.Stop()
			retryTimer = nil
			retryCh = nil
		}
	}
	defer stopRetry()

	scheduleRetry := func() {
		if len(c.uncommitted) == 0 || c.retryInterval >= c.commitInterval {
			stopRetry()
			return
		}
		if retryTimer == nil {
			retryTimer = time.NewTimer(c.retryInterval)
		} else {
			retryTimer.Reset(c.retryInterval)
		}
		retryCh = retryTimer.C
	}

	for {
		select {
		case <-ticker.C:
			c.commitIfActive(ctx)
			scheduleRetry()
		case <-retryCh:
			retryCh = nil
			c.commitIfActive(ctx)
			scheduleRetry()
		case req := <-c.reqs:
			stopRetry()
			req.reply <- c.commitPending(req.ctx)
		case <-c.stop:
			return
		}
	}
}

// Stop 停止提交循环并等待其退出。
func (c *Committer) Stop() {
	close(c.stop)
	<-c.done
}

// Flush 同步提交当前全部待提交位移，返回其结果。
func (c *Committer) Flush(ctx context.Context) error {
	req := &flushRequest{ctx: ctx, reply: make(chan error, 1)}
	select {
	case c.reqs <- req:
	case <-c.done:
		return errCommitterStopped
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Committer) commitIfActive(ctx context.Context) {
	if ctx.Err() == nil {
		_ = c.commitPending(ctx)
	}
}

// commitPending 把 Tracker 中新推进的位移并入待提交集合并提交。
func (c *Committer) commitPending(ctx context.Context) error {
	c.merge(c.tracker.TakePending())
	if len(c.uncommitted) == 0 {
		return nil
	}

	offsets := c.uncommitted
	retry, err := c.commit(ctx, cloneOffsets(offsets))
	for topic, partitions := range offsets {
		for partition, offset := range partitions {
			if r, stillPending := retry[topic][partition]; stillPending && r == offset {
				continue
			}
			c.setCommitted(topic, partition, offset)
		}
	}
	c.uncommitted = retry
	c.prune(retry)

	if err == nil {
		c.failures = 0
		return nil
	}
	if ctx.Err() != nil {
		// 提交是因为 ctx 结束而中断的（消费循环正在停止，或 Flush 超时）：
		// 不算作 broker 故障，待提交的位移原样保留，由调用方决定下一步。
		return err
	}
	c.failures++
	if len(c.uncommitted) == 0 {
		// 需要重试的部分为空（只剩被引擎放弃的分区）：没有可重试的东西。
		c.logger.Warn("commit offsets failed; nothing left to retry", "error", err)
		c.failures = 0
		return err
	}
	if c.failures < c.maxFailures {
		c.logger.Warn("commit offsets failed, will retry",
			"failures", c.failures, "offsets", c.uncommitted, "error", err)
		return err
	}

	// 连续失败次数过多：放弃这批位移。它们对应的消息尚未确认，之后会被重新投递，
	// 至少一次的语义不受影响，代价只是一些重复处理。
	c.logger.Warn("dropping uncommitted offsets after repeated commit failures; these messages will be redelivered",
		"failures", c.failures, "offsets", c.uncommitted, "error", err)
	c.uncommitted = nil
	c.failures = 0
	return err
}

// merge 把新推进的位移并入待提交集合，丢弃不高于已提交位置的位移。
func (c *Committer) merge(pending Offsets) {
	for topic, partitions := range pending {
		for partition, offset := range partitions {
			if high, ok := c.committed[topic][partition]; ok && offset.Next <= high.Next {
				delete(partitions, partition)
				continue
			}
			if c.uncommitted == nil {
				c.uncommitted = Offsets{}
			}
			target := c.uncommitted[topic]
			if target == nil {
				target = map[int32]Offset{}
				c.uncommitted[topic] = target
			}
			if cur, ok := target[partition]; !ok || offset.Next > cur.Next {
				target[partition] = offset
			}
		}
	}
}

func (c *Committer) setCommitted(topic string, partition int32, offset Offset) {
	target := c.committed[topic]
	if target == nil {
		target = map[int32]Offset{}
		c.committed[topic] = target
	}
	if cur, ok := target[partition]; !ok || offset.Next > cur.Next {
		target[partition] = offset
	}
}

// prune 清理空的分区表。
func (c *Committer) prune(offsets Offsets) {
	for topic, partitions := range offsets {
		if len(partitions) == 0 {
			delete(offsets, topic)
		}
	}
}
