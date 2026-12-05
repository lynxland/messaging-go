package kafkago_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/kafkago"
	"github.com/lynxland/messaging-go/internal/inttest"
)

// TestIntegration 针对 MESSAGING_KAFKA_BROKERS 指定的真实 Kafka 运行集成测试，
// 未设置时跳过：
//
//	MESSAGING_KAFKA_BROKERS=127.0.0.1:9092 go test ./... -run TestIntegration -count=1 -v
func TestIntegration(t *testing.T) {
	inttest.Run(t, inttest.Driver{
		Name:        "kafkago",
		Env:         "MESSAGING_KAFKA_BROKERS",
		NewAdmin:    newAdmin,
		NewSender:   newSender,
		NewReceiver: newReceiver,
		SubscribeOptions: func(_, group string) []messaging.SubscribeOption {
			return []messaging.SubscribeOption{messaging.WithGroup(group)}
		},
		Topic:     kafkago.Topic,
		Partition: kafkago.Partition,
		Offset:    kafkago.Offset,
		Lag: func(ctx context.Context, receiver messaging.Receiver, destination, group string) (map[int32]int64, error) {
			lags, err := receiver.(*kafkago.Receiver).Lag(ctx, destination, group)
			if err != nil {
				return nil, err
			}
			byPartition := make(map[int32]int64, len(lags))
			for _, lag := range lags {
				byPartition[lag.Partition] = lag.Lag
			}
			return byPartition, nil
		},
		PartitionOf: func(key string, n int) int {
			return kafkago.FNV1a.Partition([]byte(key), n)
		},
	})
}

func newSender(brokers []string, logger *slog.Logger, opts inttest.SenderOptions) (messaging.Sender, error) {
	cfg := kafkago.SenderConfig{
		Conn: kafkago.ConnConfig{Brokers: brokers, Logger: logger},
	}
	switch opts.Partitioner {
	case inttest.BuiltinPartitioner:
		cfg.Default.Partitioner = kafkago.FNV1a
	case inttest.FuncPartitioner:
		cfg.Default.Partitioner = kafkago.FuncPartitioner(kafkago.FNV1a.Partition)
	}
	if opts.LogicalTopic != "" {
		cfg.Topics = map[string]kafkago.ProducerConfig{
			opts.LogicalTopic: {Topic: opts.PhysicalTopic},
		}
	}
	return kafkago.NewSender(cfg)
}

func newReceiver(brokers []string, logger *slog.Logger, opts inttest.ReceiverOptions) (messaging.Receiver, error) {
	cfg := kafkago.ReceiverConfig{
		Conn: kafkago.ConnConfig{Brokers: brokers, Logger: logger},
		Default: kafkago.ConsumerConfig{
			DrainTimeout:   opts.DrainTimeout,
			CommitInterval: opts.CommitInterval,
		},
	}
	if opts.FromEarliest {
		cfg.Default.StartOffset = kafkago.StartAtEarliest
	}
	if opts.LogicalTopic != "" {
		cfg.Topics = map[string]kafkago.ConsumerConfig{
			opts.LogicalTopic: {
				Topic: opts.PhysicalTopic,
				Group: opts.ExplicitGroup,
			},
		}
	}
	return kafkago.NewReceiver(cfg)
}

// admin 用 kafka-go 的管理客户端实现 inttest.Admin。
type admin struct {
	client *kafka.Client
}

func newAdmin(brokers []string) inttest.Admin {
	return &admin{client: &kafka.Client{Addr: kafka.TCP(brokers...), Timeout: 20 * time.Second}}
}

func (a *admin) CreateTopic(ctx context.Context, name string, partitions int) error {
	resp, err := a.client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Topics: []kafka.TopicConfig{{Topic: name, NumPartitions: partitions, ReplicationFactor: 1}},
	})
	if err != nil {
		return err
	}
	for topic, err := range resp.Errors {
		if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
			return fmt.Errorf("%s: %w", topic, err)
		}
	}
	for {
		meta, err := a.client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{name}})
		if err == nil && len(meta.Topics) == 1 && leadersElected(meta.Topics[0].Partitions, partitions) {
			return nil
		}
		select {
		case <-ctx.Done():
			if err == nil {
				err = ctx.Err()
			}
			return fmt.Errorf("topic %s did not become ready: %w", name, err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// leadersElected 判断 topic 的全部分区是否已就绪。分区刚创建、leader 尚未选出时 broker 会在分区上
// 返回 LEADER_NOT_AVAILABLE；此时元数据里已经能看到分区，但向它写入可能失败。
func leadersElected(partitions []kafka.Partition, want int) bool {
	if len(partitions) != want {
		return false
	}
	for _, p := range partitions {
		if p.Error != nil {
			return false
		}
	}
	return true
}

func (a *admin) DeleteTopics(ctx context.Context, names []string) error {
	_, err := a.client.DeleteTopics(ctx, &kafka.DeleteTopicsRequest{Topics: names})
	return err
}

func (a *admin) DeleteGroups(ctx context.Context, names []string) error {
	_, err := a.client.DeleteGroups(ctx, &kafka.DeleteGroupsRequest{GroupIDs: names})
	return err
}
