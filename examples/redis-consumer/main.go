// Redis 消费端示例：以 4 个并发 worker 消费"订单已创建"事件，处理失败的消息转入死信队列。
//
// 环境变量：
//
//	REDIS_ADDR    Redis 地址（默认 127.0.0.1:6379）
//	REDIS_DEST    stream 或 channel（默认 messaging-go-demo）
//	REDIS_MODE    stream（默认）、pubsub 或 shardpubsub
//	REDIS_GROUP   stream 模式的消费组（默认 order-service）；Pub/Sub 是广播，没有消费组
//	REDIS_SHARDS  shardpubsub 模式下每个目的地的分片数（默认 3），要与生产端一致
//
// Ctrl+C 优雅停止：等待在途消息处理完成后才退出。
package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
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
	mode := getenv("REDIS_MODE", "stream")

	// 三种模式的 Receiver 接口相同，只是构造函数与配置不同。
	conn := redis.ConnConfig{Addrs: []string{addr}}
	var receiver messaging.Receiver
	var sender messaging.Sender
	var err error
	switch mode {
	case "stream":
		receiver, err = redis.NewStreamReceiver(redis.StreamReceiverConfig{Conn: conn})
		if err != nil {
			log.Fatalf("create receiver: %v", err)
		}
		sender, err = redis.NewStreamSender(redis.StreamSenderConfig{
			Conn:    conn,
			Default: redis.StreamProducerConfig{ApproxMaxLen: 1_000_000},
		})
	case "pubsub":
		receiver, err = redis.NewPubSubReceiver(redis.PubSubReceiverConfig{Conn: conn})
		if err != nil {
			log.Fatalf("create receiver: %v", err)
		}
		sender, err = redis.NewPubSubSender(redis.PubSubSenderConfig{Conn: conn})
	case "shardpubsub":
		shardsCfg := redis.ShardConfig{Shards: shards()}
		receiver, err = redis.NewShardPubSubReceiver(redis.ShardPubSubReceiverConfig{Conn: conn, Shards: shardsCfg})
		if err != nil {
			log.Fatalf("create receiver: %v", err)
		}
		sender, err = redis.NewShardPubSubSender(redis.ShardPubSubSenderConfig{Conn: conn, Shards: shardsCfg})
	default:
		log.Fatalf("unknown REDIS_MODE %q (want stream, pubsub or shardpubsub)", mode)
	}
	if err != nil {
		log.Fatalf("create sender: %v", err)
	}

	// 死信队列用同一个 Redis 的生产端投递失败的消息：Streams 模式下是 "<dest>.DLT" 这个 stream，
	// Pub/Sub 模式下是同名 channel（需要有人订阅才能看到）。
	producer, err := messaging.NewProducer(sender)
	if err != nil {
		log.Fatalf("create producer: %v", err)
	}
	defer producer.Close()

	consumer, err := messaging.NewConsumer(receiver,
		messaging.WithConsumeMiddleware(
			messaging.Recover(),                      // 把 handler 的 panic 转成 error
			messaging.Retry(3, 500*time.Millisecond), // 瞬时失败重试
			messaging.Logging(),                      // Debug 级别记录每条消息的处理
		),
		// Retry 之后仍然失败的消息转入 "<dest>.DLT"，并视为已处理。
		messaging.WithErrorHandler(messaging.DLQErrorHandler(producer, "")),
		messaging.WithLogger(slog.Default()),
	)
	if err != nil {
		log.Fatalf("create consumer: %v", err)
	}

	// 泛型订阅：消息体自动解码为 OrderCreated。只有 Streams 模式有消费组。
	opts := []messaging.SubscribeOption{
		messaging.WithConcurrency(4), // 同一订单号（Key）的消息保持顺序
	}
	if mode == "stream" {
		opts = append(opts, messaging.WithGroup(getenv("REDIS_GROUP", "order-service")))
	}
	err = messaging.SubscribeTyped[OrderCreated](consumer, dest, handleOrderCreated, opts...)
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}

	// 收到退出信号后优雅停止，最多等待 30 秒。
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Println("stopping...")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := consumer.Stop(ctx); err != nil {
			log.Printf("stop: %v", err)
		}
	}()

	// Start 阻塞直到 Stop 被调用；只有订阅因错误而停止时才会返回非 nil error。
	// 在 Kratos 中可以直接把 consumer 作为 kratos.Server 注册，无需手写这部分。
	if err := consumer.Start(context.Background()); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("consumer stopped with error: %v", err)
		os.Exit(1)
	}
}

// handleOrderCreated 是业务处理逻辑。返回 error 表示处理失败。
func handleOrderCreated(ctx context.Context, msg *messaging.TypedMessage[OrderCreated]) error {
	log.Printf("received order %s user=%s amount=%.2f key=%s id=%s",
		msg.Payload.OrderID, msg.Payload.UserID, msg.Payload.Amount, msg.Key, msg.Header(messaging.HeaderID))
	return nil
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
