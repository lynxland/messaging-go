// Redis 生产端示例：每隔一秒发送一条"订单已创建"事件。
//
// 环境变量：
//
//	REDIS_ADDR    Redis 地址（默认 127.0.0.1:6379）
//	REDIS_DEST    stream 或 channel（默认 messaging-go-demo）
//	REDIS_MODE    stream（默认）、pubsub 或 shardpubsub
//	REDIS_SHARDS  shardpubsub 模式下每个目的地的分片数（默认 3），收发两端要一致
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strconv"
	"time"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/redis"
)

// OrderCreated 是订单已创建事件。
type OrderCreated struct {
	OrderID string  `json:"order_id"`
	UserID  string  `json:"user_id"`
	Amount  float64 `json:"amount"`
}

func main() {
	addr := getenv("REDIS_ADDR", "127.0.0.1:6379")
	dest := getenv("REDIS_DEST", "messaging-go-demo")

	// 三种模式的 Sender 接口相同，只是构造函数与配置不同。
	conn := redis.ConnConfig{Addrs: []string{addr}}
	var sender messaging.Sender
	var err error
	switch mode := getenv("REDIS_MODE", "stream"); mode {
	case "stream":
		// Streams：持久化、可重放，至少一次投递。用 ApproxMaxLen 限制 stream 的长度。
		sender, err = redis.NewStreamSender(redis.StreamSenderConfig{
			Conn:    conn,
			Default: redis.StreamProducerConfig{ApproxMaxLen: 1_000_000},
		})
	case "pubsub":
		// Pub/Sub：广播，不在线的消费者收不到。
		sender, err = redis.NewPubSubSender(redis.PubSubSenderConfig{Conn: conn})
	case "shardpubsub":
		// Shard Pub/Sub：把目的地拆成多个 channel，发布端在分片之间轮询（有 Key 时按 Key 固定分片）。
		sender, err = redis.NewShardPubSubSender(redis.ShardPubSubSenderConfig{
			Conn:   conn,
			Shards: redis.ShardConfig{Shards: shards()},
		})
	default:
		log.Fatalf("unknown REDIS_MODE %q (want stream, pubsub or shardpubsub)", mode)
	}
	if err != nil {
		log.Fatalf("create sender: %v", err)
	}
	defer sender.Close()

	producer, err := messaging.NewProducer(sender,
		// 发送中间件：以 net/http 中间件的方式为所有出站消息补充消息头。
		messaging.WithSendMiddleware(func(next messaging.SendFunc) messaging.SendFunc {
			return func(ctx context.Context, destination string, msgs ...*messaging.Message) error {
				for _, msg := range msgs {
					msg.SetHeader("source", "example-producer")
				}
				return next(ctx, destination, msgs...)
			}
		}),
	)
	if err != nil {
		log.Fatalf("create producer: %v", err)
	}

	for i := 0; ; i++ {
		order := OrderCreated{
			OrderID: fmt.Sprintf("order-%06d", i),
			UserID:  fmt.Sprintf("user-%03d", rand.IntN(50)),
			Amount:  float64(rand.IntN(50000)) / 100,
		}
		// MarshalAndSend：把业务对象编码为 JSON（WithMarshaler 可换）并发送。
		// Key 使用订单号：Streams 模式下同一订单的消息在同一个消费者内保持顺序。
		err := producer.MarshalAndSend(context.Background(), dest, order,
			messaging.WithKey(order.OrderID),
		)
		if err != nil {
			log.Printf("send failed: %v", err)
			time.Sleep(time.Second)
			continue
		}
		log.Printf("sent %s amount=%.2f", order.OrderID, order.Amount)
		time.Sleep(time.Second)
	}
}

func shards() int {
	n, err := strconv.Atoi(getenv("REDIS_SHARDS", "3"))
	if err != nil || n < 1 {
		log.Fatalf("REDIS_SHARDS must be a positive integer")
	}
	return n
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
