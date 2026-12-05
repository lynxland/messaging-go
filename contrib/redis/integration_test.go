package redis_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/redis"
	"github.com/lynxland/messaging-go/internal/inttest"
)

// 集成测试对真实的 Redis（>= 6.2，需要 XAUTOCLAIM）跑与单元测试相同的场景，验证 miniredis 与
// 真实服务器在待确认列表、消费者清理、Pub/Sub 分发上的行为一致；并运行 inttest 的驱动契约
// （停止及时返回、不泄漏 goroutine、引擎不可达时启动报错）。未设置 MESSAGING_REDIS_ADDR 时跳过：
//
//	MESSAGING_REDIS_ADDR=127.0.0.1:26379 go test ./... -run TestIntegration -count=1 -v
//	MESSAGING_REDIS_VERBOSE=1 ...   # 额外输出引擎内部的日志
//
// 场景只创建 mgo-it- 前缀的 stream，并在结束时删除。
func TestIntegration(t *testing.T) {
	for _, mode := range []string{"Streams", "PubSub", "ShardPubSub"} {
		inttest.Run(t, redisDriver(mode))
	}

	addr := os.Getenv("MESSAGING_REDIS_ADDR")
	if addr == "" {
		t.Skip("set MESSAGING_REDIS_ADDR to run Redis integration tests")
	}
	client := goredis.NewClient(&goredis.Options{Addr: addr, DialTimeout: 5 * time.Second})
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping %s: %v", addr, err)
	}
	var major, minor int
	for _, line := range strings.Split(client.Info(ctx, "server").Val(), "\n") {
		if _, err := fmt.Sscanf(strings.TrimSpace(line), "redis_version:%d.%d", &major, &minor); err == nil {
			break
		}
	}
	if major < 6 || (major == 6 && minor < 2) {
		t.Skipf("Redis %d.%d does not support XAUTOCLAIM (needs >= 6.2)", major, minor)
	}

	runStreamScenarios(t, client)
	runPubSubScenarios(t, client)
	runShardScenarios(t, client)
}

// redisDriver 返回 mode 对应的 inttest.Driver。Redis 没有管理客户端，所以只运行契约场景；
// 三种模式各自实现了一对 Sender / Receiver，都要遵守同一份契约。
func redisDriver(mode string) inttest.Driver {
	d := inttest.Driver{
		Name: mode,
		Env:  "MESSAGING_REDIS_ADDR",
		// 本机已关闭的端口：连接立即被拒绝。
		Unreachable: []string{"127.0.0.1:1"},
	}
	switch mode {
	case "Streams":
		d.SubscribeOptions = func(_, group string) []messaging.SubscribeOption {
			return []messaging.SubscribeOption{messaging.WithGroup(group)}
		}
		d.NewSender = func(addresses []string, _ *slog.Logger, _ inttest.SenderOptions) (messaging.Sender, error) {
			return redis.NewStreamSender(redis.StreamSenderConfig{Conn: redis.ConnConfig{Addrs: addresses}})
		}
		d.NewReceiver = func(addresses []string, _ *slog.Logger, _ inttest.ReceiverOptions) (messaging.Receiver, error) {
			return redis.NewStreamReceiver(redis.StreamReceiverConfig{
				Conn: redis.ConnConfig{Addrs: addresses},
				Default: redis.StreamConsumerConfig{
					DrainTimeout: time.Second,
				},
			})
		}
	case "PubSub":
		d.NewSender = func(addresses []string, _ *slog.Logger, _ inttest.SenderOptions) (messaging.Sender, error) {
			return redis.NewPubSubSender(redis.PubSubSenderConfig{Conn: redis.ConnConfig{Addrs: addresses}})
		}
		d.NewReceiver = func(addresses []string, _ *slog.Logger, _ inttest.ReceiverOptions) (messaging.Receiver, error) {
			return redis.NewPubSubReceiver(redis.PubSubReceiverConfig{
				Conn:    redis.ConnConfig{Addrs: addresses},
				Default: redis.PubSubConsumerConfig{DrainTimeout: time.Second},
			})
		}
	case "ShardPubSub":
		d.NewSender = func(addresses []string, _ *slog.Logger, _ inttest.SenderOptions) (messaging.Sender, error) {
			return redis.NewShardPubSubSender(redis.ShardPubSubSenderConfig{
				Conn:   redis.ConnConfig{Addrs: addresses},
				Shards: redis.ShardConfig{Shards: 2},
			})
		}
		d.NewReceiver = func(addresses []string, _ *slog.Logger, _ inttest.ReceiverOptions) (messaging.Receiver, error) {
			return redis.NewShardPubSubReceiver(redis.ShardPubSubReceiverConfig{
				Conn:    redis.ConnConfig{Addrs: addresses},
				Shards:  redis.ShardConfig{Shards: 2},
				Default: redis.PubSubConsumerConfig{DrainTimeout: time.Second},
			})
		}
	}
	return d
}
