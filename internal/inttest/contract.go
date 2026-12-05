package inttest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"testing"
	"time"

	"github.com/lynxland/messaging-go"
)

// 契约场景：每个驱动都必须满足的行为，与具体的消息引擎无关。它们只需要 Driver.NewSender / NewReceiver；
// 提供了 NewAdmin 的驱动会先为 NoGoroutineLeak 建好 destination。
//
// 这些场景是机制守卫：驱动若忘记关闭自己创建的底层资源（连接池、后台协程），或者把连接错误交给
// 后台重连循环静默吞掉，会在这里失败，而不是等到进程 goroutine 持续增长、消费者无声空转才被发现。
func runContract(t *testing.T, d Driver) {
	t.Run("NoGoroutineLeak", func(t *testing.T) { testNoGoroutineLeak(t, d) })
	if d.Unreachable != nil {
		t.Run("UnreachableAtStartFails", func(t *testing.T) { testUnreachableAtStartFails(t, d) })
	}
}

// newIdleConsumer 创建一个订阅了 destination、handler 永远不会被调用的 Consumer（destination 上没有生产者）。
// group 由调用方给出：每轮用新的 group，避免同一消费组连续加入 / 离开触发 rebalance 等待。
func newIdleConsumer(t *testing.T, d Driver, addresses []string, destination, group string) *messaging.Consumer {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	receiver, err := d.NewReceiver(addresses, logger, ReceiverOptions{})
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}
	consumer, err := messaging.NewConsumer(receiver, messaging.WithLogger(logger))
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	t.Cleanup(func() {
		if err := stop(consumer); err != nil {
			t.Errorf("cleanup Stop: %v", err)
		}
	})
	opts := subscribeOptions(d, destination, group)
	if err := consumer.Subscribe(destination, func(context.Context, *messaging.Message) error { return nil }, opts...); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return consumer
}

// testNoGoroutineLeak 覆盖：Sender / Receiver 关闭后不遗留 goroutine。
//
// 驱动自建的连接池、后台重连协程等必须在 Close 时一并释放。泄漏的 goroutine 往往同时持有连接与内存，
// 在长期运行的进程里会持续累积。
func testNoGoroutineLeak(t *testing.T, d Driver) {
	addresses, ok := brokersFromEnv(d.Env)
	if !ok {
		t.Skipf("set %s to run", d.Env)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// 每次用新的名字：Kafka 删除 topic 是异步的，固定名在上一个驱动的 Cleanup 之后可能仍处于
	// 删除中，此时重建同名 topic 会让元数据长期认为它不存在。
	destination := uniqueName("contract-leak")
	var groups []string
	if d.NewAdmin != nil {
		// 需要预先创建资源的引擎（Kafka 的 topic）：借语义场景的管理客户端建好 destination。
		admin := d.NewAdmin(addresses)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := admin.CreateTopic(ctx, destination, 1); err != nil {
			t.Fatalf("create topic %s: %v", destination, err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = admin.DeleteTopics(ctx, []string{destination})
			_ = admin.DeleteGroups(ctx, groups)
		})
	}
	// warmUp 表示这是预热轮：此时 topic 刚建好，broker 的元数据可能还没对新建的 producer 可见
	// （franz-go 对未知 topic 快速失败，不内部重试），所以 Send 失败时重试而不是判定泄漏。
	cycle := func(warmUp bool) {
		sender, err := d.NewSender(addresses, logger, SenderOptions{})
		if err != nil {
			t.Fatalf("new sender: %v", err)
		}
		for attempt := 0; ; attempt++ {
			err = sender.Send(context.Background(), destination, messaging.NewMessage([]byte("leak")))
			if err == nil || !warmUp || attempt >= 10 {
				break
			}
			_ = sender.Close()
			time.Sleep(500 * time.Millisecond)
			sender, err = d.NewSender(addresses, logger, SenderOptions{})
			if err != nil {
				t.Fatalf("new sender: %v", err)
			}
		}
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
		if err := sender.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		group := uniqueName("grp")
		groups = append(groups, group)
		consumer := newIdleConsumer(t, d, addresses, destination, group)
		startErr := start(t, consumer)
		time.Sleep(200 * time.Millisecond)
		if err := stop(consumer); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		expectStopped(t, startErr)
	}

	// 预热：让驱动建立连接、启动它需要的后台 goroutine，得到一个稳定的基线。
	cycle(true)
	before := runtime.NumGoroutine()
	for range 3 {
		cycle(false)
	}

	// 底层库释放连接、退出后台协程可能略有延迟，轮询等待而不是只看一眼。
	deadline := time.Now().Add(5 * time.Second)
	for {
		after := runtime.NumGoroutine()
		if after <= before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines before, %d after 3 sender/receiver cycles: Close does not release its background goroutines",
				before, after)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// startLimit 是 UnreachableAtStartFails 中给驱动自行报错留出的时间。
const startLimit = 10 * time.Second

// testUnreachableAtStartFails 覆盖：引擎不可达时启动消费者必须报错，不能静默挂住。
//
// 配置写错地址、目标实例宕机时，调用方需要立刻得到一个可以重试或告警的错误。如果驱动把订阅交给
// 后台 goroutine 并吞掉连接错误，Consumer 看起来在正常运行，实际上永远收不到消息。
func testUnreachableAtStartFails(t *testing.T, d Driver) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	receiver, err := d.NewReceiver(d.Unreachable, logger, ReceiverOptions{})
	if err != nil {
		// 构造期就拒绝也是正确的做法。
		return
	}
	consumer, err := messaging.NewConsumer(receiver, messaging.WithLogger(logger))
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	t.Cleanup(func() { _ = stop(consumer) })
	if err := consumer.Subscribe("mgo-it-contract-unreachable", func(context.Context, *messaging.Message) error {
		return nil
	}, subscribeOptions(d, "mgo-it-contract-unreachable", "mgo-it-contract-unreachable")...); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), startLimit)
	defer cancel()
	started := time.Now()
	errCh := make(chan error, 1)
	go func() { errCh <- consumer.Start(ctx) }()

	select {
	case err := <-errCh:
		// 区分两种情况：驱动自己报了错（ctx 还没到期，Start 已经返回）；或者驱动一直没返回，
		// 直到测试给 Start 的 ctx 到期才把 Receive 召回（此时 Start 返回 nil 或包装后的 ctx 错误）。
		if ctx.Err() != nil && (err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			t.Fatalf("Start was still running %v after subscribing to an unreachable engine and only returned %v "+
				"when the context expired: the connection error never surfaced", time.Since(started), err)
		}
		if err == nil {
			t.Fatalf("Start = nil with an unreachable engine, want an error")
		}
	case <-time.After(startLimit + 2*time.Second):
		t.Fatalf("Start did not return within %v with an unreachable engine: a blocking call ignores context cancellation",
			startLimit)
	}
}

// subscribeOptions 返回驱动为 destination 附加的订阅参数；驱动没有声明时为空。
func subscribeOptions(d Driver, destination, group string) []messaging.SubscribeOption {
	if d.SubscribeOptions == nil {
		return nil
	}
	return d.SubscribeOptions(destination, group)
}
