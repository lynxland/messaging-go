package franz_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	kgo "github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/franz"
	"github.com/lynxland/messaging-go/internal/inttest"
)

// TestIntegration 针对 MESSAGING_KAFKA_BROKERS 指定的真实 Kafka 运行集成测试，
// 未设置时跳过：
//
//	MESSAGING_KAFKA_BROKERS=127.0.0.1:9092 go test ./... -run TestIntegration -count=1 -v
func TestIntegration(t *testing.T) {
	inttest.Run(t, inttest.Driver{
		Name:        "franz",
		Env:         "MESSAGING_KAFKA_BROKERS",
		NewAdmin:    newAdmin,
		NewSender:   newSender,
		NewReceiver: newReceiver,
		SubscribeOptions: func(_, group string) []messaging.SubscribeOption {
			return []messaging.SubscribeOption{messaging.WithGroup(group)}
		},
		Topic:     franz.Topic,
		Partition: franz.Partition,
		Offset:    franz.Offset,
		Lag: func(ctx context.Context, receiver messaging.Receiver, destination, group string) (map[int32]int64, error) {
			lags, err := receiver.(*franz.Receiver).Lag(ctx, destination, group)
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
			return franz.FNV1a.Partition([]byte(key), n)
		},
	})
}

func newSender(brokers []string, logger *slog.Logger, opts inttest.SenderOptions) (messaging.Sender, error) {
	cfg := franz.SenderConfig{
		Conn: franz.ConnConfig{Brokers: brokers, Logger: logger},
	}
	switch opts.Partitioner {
	case inttest.BuiltinPartitioner:
		cfg.Default.Partitioner = franz.FNV1a
	case inttest.FuncPartitioner:
		cfg.Default.Partitioner = franz.FuncPartitioner(franz.FNV1a.Partition)
	}
	if opts.LogicalTopic != "" {
		cfg.Topics = map[string]franz.ProducerConfig{
			opts.LogicalTopic: {Topic: opts.PhysicalTopic},
		}
	}
	return franz.NewSender(cfg)
}

func newReceiver(brokers []string, logger *slog.Logger, opts inttest.ReceiverOptions) (messaging.Receiver, error) {
	cfg := franz.ReceiverConfig{
		Conn: franz.ConnConfig{Brokers: brokers, Logger: logger},
		Default: franz.ConsumerConfig{
			DrainTimeout:   opts.DrainTimeout,
			CommitInterval: opts.CommitInterval,
		},
	}
	if opts.FromEarliest {
		cfg.Default.StartOffset = franz.StartAtEarliest
	}
	if opts.LogicalTopic != "" {
		cfg.Topics = map[string]franz.ConsumerConfig{
			opts.LogicalTopic: {
				Topic: opts.PhysicalTopic,
				Group: opts.ExplicitGroup,
			},
		}
	}
	return franz.NewReceiver(cfg)
}

// admin 用 franz-go 的管理接口实现 inttest.Admin。
type admin struct {
	client *kgo.Client
}

func newAdmin(brokers []string) inttest.Admin {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("messaging-go-inttest"))
	if err != nil {
		// 只会在配置非法时发生，测试环境下直接 panic 更直观。
		panic(fmt.Sprintf("create admin client: %v", err))
	}
	return &admin{client: client}
}

func (a *admin) CreateTopic(ctx context.Context, name string, partitions int) error {
	// 必须用 NewPtr 取默认超时：零值请求的 TimeoutMillis 是 0，Kafka 4.4 会直接回 REQUEST_TIMED_OUT。
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: name, NumPartitions: int32(partitions), ReplicationFactor: 1}}
	resp, err := req.RequestWith(ctx, a.client)
	if err != nil {
		return err
	}
	for _, topic := range resp.Topics {
		// TOPIC_ALREADY_EXISTS 视为成功。
		if topic.ErrorCode != 0 && topic.ErrorCode != 36 {
			return fmt.Errorf("%s: %w", topic.Topic, kerr.ErrorForCode(topic.ErrorCode))
		}
	}
	for {
		meta, err := (&kmsg.MetadataRequest{Topics: []kmsg.MetadataRequestTopic{{Topic: &name}}}).RequestWith(ctx, a.client)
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
func leadersElected(partitions []kmsg.MetadataResponseTopicPartition, want int) bool {
	if len(partitions) != want {
		return false
	}
	for _, p := range partitions {
		if p.ErrorCode != 0 {
			return false
		}
	}
	return true
}

func (a *admin) DeleteTopics(ctx context.Context, names []string) error {
	// 与 CreateTopic 同理，用 NewPtr 取默认超时。
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.TopicNames = names // v0-v5 使用的字段
	// franz-go 会与 broker 协商到双方都支持的最高版本；v6+ 只序列化 Topics、忽略 TopicNames，
	// 所以两套字段都要填，否则在支持新版本的 broker 上会静默地什么都不删。
	for _, name := range names {
		topic := name
		req.Topics = append(req.Topics, kmsg.DeleteTopicsRequestTopic{Topic: &topic})
	}
	_, err := req.RequestWith(ctx, a.client)
	return err
}

func (a *admin) DeleteGroups(ctx context.Context, names []string) error {
	_, err := (&kmsg.DeleteGroupsRequest{Groups: names}).RequestWith(ctx, a.client)
	return err
}
