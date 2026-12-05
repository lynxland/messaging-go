// 生产端示例：每隔一秒发送一条"订单已创建"事件。
//
// 环境变量：
//
//	KAFKA_BROKERS  broker 地址，逗号分隔（默认 127.0.0.1:9092）
//	KAFKA_TOPIC    topic（默认 messaging-go-demo）
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"github.com/lynxland/messaging-go"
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

	// 两个 Kafka 驱动的用法完全一致，把 kafkago 换成 franz 即可切换。
	sender, err := kafkago.NewSender(kafkago.SenderConfig{
		Conn: kafkago.ConnConfig{Brokers: brokers},
	})
	// sender, err := franz.NewSender(franz.SenderConfig{
	// 	Conn: franz.ConnConfig{Brokers: brokers},
	// })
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
		// Key 使用订单号：同一订单的消息会落到同一分区，消费端保持顺序。
		err := producer.MarshalAndSend(context.Background(), topic, order,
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

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
