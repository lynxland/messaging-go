package redis

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxland/messaging-go"
	messagingloop "github.com/lynxland/messaging-go/internal/loop"
)

// slotQueueSize 是每个 worker 的排队长度：正在处理一条 + 排队一条。
// 排队的消息尚未开始处理，停止时会被直接丢弃。
const slotQueueSize = 1

// runWorkers 运行消费循环，语义与 Kafka 驱动的消费循环一致：
//
//   - 按 Key 哈希把消息分配到固定 worker（相同 Key 保持顺序），没有 Key 时轮询；
//   - handler 返回 error 时循环停止，该错误作为返回值；
//   - 停止时不再开始处理排队中的消息，在途 handler 最长等待 drainTimeout，超时后强制中断。
//
// pump 在当前 goroutine 中运行并持续投递消息：dispatch 返回 false 表示正在停止，pump 应立即返回。
// ctx 被取消时 pump 必须返回；返回非 nil error 表示引擎遇到无法恢复的错误。
func runWorkers(ctx context.Context, handler messaging.HandlerFunc, concurrency int, drainTimeout time.Duration,
	pump func(ctx context.Context, dispatch func(*messaging.Message) bool) error) error {
	if concurrency < 1 {
		concurrency = 1
	}
	if drainTimeout <= 0 {
		drainTimeout = defaultDrainTimeout
	}

	stopCtx, stop := context.WithCancel(ctx)
	defer stop()

	// handler 使用去掉取消信号的 ctx：停止时不打断正在处理的消息，只在等待超时后才取消它强制中断。
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()

	l := &workerLoop{
		handler:    handler,
		handlerCtx: handlerCtx,
		stopCtx:    stopCtx,
		stop:       stop,
		slots:      make([]chan *messaging.Message, concurrency),
	}
	var wg sync.WaitGroup
	for i := range l.slots {
		l.slots[i] = make(chan *messaging.Message, slotQueueSize)
		wg.Add(1)
		go func(ch <-chan *messaging.Message) {
			defer wg.Done()
			for msg := range ch {
				// 停止过程中，尚未开始处理的消息直接丢弃。
				if l.stopCtx.Err() != nil {
					continue
				}
				if err := l.handler(l.handlerCtx, msg); err != nil {
					l.fail(fmt.Errorf("handle message from %s: %w", msg.Destination, err))
				}
			}
		}(l.slots[i])
	}

	pumpErr := pump(stopCtx, l.dispatch)
	stop()
	for _, ch := range l.slots {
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
	case <-time.After(drainTimeout):
		drainErr = fmt.Errorf("%w after %s", messagingloop.ErrDrainTimeout, drainTimeout)
		cancelHandlers()
		<-drained
	}
	return errors.Join(l.fatalErr, drainErr, pumpErr)
}

// workerLoop 保存一次 runWorkers 的运行时状态。
type workerLoop struct {
	handler    messaging.HandlerFunc
	handlerCtx context.Context
	stopCtx    context.Context
	stop       context.CancelFunc
	slots      []chan *messaging.Message

	once     sync.Once
	fatalErr error
	rr       atomic.Uint64 // 没有 Key 的消息的轮询计数
}

// dispatch 把消息投递到对应的 worker。返回 false 表示正在停止。
func (l *workerLoop) dispatch(msg *messaging.Message) bool {
	if l.stopCtx.Err() != nil {
		return false
	}
	select {
	case l.slots[slotFor(msg.Key, len(l.slots), &l.rr)] <- msg:
		return true
	case <-l.stopCtx.Done():
		return false
	}
}

// fail 记录首个致命错误并停止派发。
func (l *workerLoop) fail(err error) {
	l.once.Do(func() {
		l.fatalErr = err
		l.stop()
	})
}

// slotFor 为消息挑选 worker：有 Key 时按 Key 哈希，保证相同 Key 落到同一个 worker；否则轮询。
func slotFor(key string, n int, rr *atomic.Uint64) int {
	if key == "" {
		return int((rr.Add(1) - 1) % uint64(n))
	}
	return int(fnv32a(key) % uint32(n))
}

// fnv32a 返回字符串的 FNV-1a 32 位哈希。
func fnv32a(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}
