// 消费端示例：以 4 个并发 worker 消费"订单已创建"事件，处理失败的消息转入死信队列。
//
// 环境变量：
//
//	KAFKA_BROKERS  broker 地址，逗号分隔（默认 127.0.0.1:9092）
//	KAFKA_TOPIC    topic（默认 messaging-go-demo）
//	KAFKA_GROUP    消费组（默认 order-service）
//	KAFKA_DRIVER   kafkago（默认）或 franz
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
	"strings"
	"syscall"
	"time"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/franz"
	"github.com/lynxland/messaging-go/contrib/kafkago"
)

// OrderCreated 是订单已创建事件。
type OrderCreated struct {
	OrderID string  `json:"order_id"`
	UserID  string  `json:"user_id"`
	Amount  float64 `json:"amount"`
}

func main() {
	brokers := strings.Split(getenv("KAFKA_BROKERS", "127.0.0.1:9092"), ",")
	topic := getenv("KAFKA_TOPIC", "messaging-go-demo")
	group := getenv("KAFKA_GROUP", "order-service")

	// 两个 Kafka 驱动的用法完全一致，通过 KAFKA_DRIVER 切换。
	receiver, sender := newClients(getenv("KAFKA_DRIVER", "kafkago"), brokers)

	// 死信队列需要用同一个集群的生产端来投递失败的消息。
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
		// Retry 之后仍然失败的消息转入 "<topic>.DLT"，并视为已处理。
		messaging.WithErrorHandler(messaging.DLQErrorHandler(producer, "")),
		messaging.WithLogger(slog.Default()),
	)
	if err != nil {
		log.Fatalf("create consumer: %v", err)
	}

	// 泛型订阅：消息体自动解码为 OrderCreated。
	err = messaging.SubscribeTyped[OrderCreated](consumer, topic, handleOrderCreated,
		messaging.WithGroup(group),
		messaging.WithConcurrency(4), // 同一订单号（Key）的消息保持顺序
	)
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

// newClients 按驱动名创建 Receiver 与 Sender。
func newClients(name string, brokers []string) (messaging.Receiver, messaging.Sender) {
	switch name {
	case "franz":
		conn := franz.ConnConfig{Brokers: brokers}
		receiver, err := franz.NewReceiver(franz.ReceiverConfig{Conn: conn})
		if err != nil {
			log.Fatalf("create receiver: %v", err)
		}
		sender, err := franz.NewSender(franz.SenderConfig{Conn: conn})
		if err != nil {
			log.Fatalf("create sender: %v", err)
		}
		return receiver, sender
	case "", "kafkago":
		conn := kafkago.ConnConfig{Brokers: brokers}
		receiver, err := kafkago.NewReceiver(kafkago.ReceiverConfig{Conn: conn})
		if err != nil {
			log.Fatalf("create receiver: %v", err)
		}
		sender, err := kafkago.NewSender(kafkago.SenderConfig{Conn: conn})
		if err != nil {
			log.Fatalf("create sender: %v", err)
		}
		return receiver, sender
	default:
		log.Fatalf("unknown KAFKA_DRIVER %q (want kafkago or franz)", name)
		return nil, nil
	}
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
