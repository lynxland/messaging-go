package kafkago

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/internal/loop"
)

const (
	// 拉取失败后的退避时间范围。kafka-go 内部会自动重试大多数错误，这里只是避免空转。
	fetchBackoffMin = 100 * time.Millisecond
	fetchBackoffMax = 5 * time.Second
)

// Receiver 基于 kafka-go 的 Reader 实现 messaging.Receiver。
//
// 每条订阅（Receive）使用独立的 Reader 与消费组会话，Receive 返回时 Reader 随之关闭。
// Receiver 本身不持有跨订阅的资源，Close 为 no-op。
type Receiver struct {
	hasDefault bool
	def        resolvedConsumer
	topics     map[string]resolvedConsumer
}

var _ messaging.Receiver = (*Receiver)(nil)

// NewReceiver 创建消费端并校验全部配置。
func NewReceiver(cfg ReceiverConfig) (*Receiver, error) {
	hasDefault := hasConn(cfg.Conn)
	if !hasDefault && len(cfg.Topics) == 0 {
		return nil, ErrNoBrokers
	}
	base, err := resolveConsumerDefault(cfg.Default)
	if err != nil {
		return nil, err
	}
	if hasDefault {
		base.conn, err = resolveConn(cfg.Conn)
		if err != nil {
			return nil, err
		}
	}

	var topics map[string]resolvedConsumer
	if len(cfg.Topics) > 0 {
		topics = make(map[string]resolvedConsumer, len(cfg.Topics))
		for logical, ov := range cfg.Topics {
			if logical == "" {
				return nil, fmt.Errorf("messaging/kafkago: logical topic name must not be empty")
			}
			var topicConn resolvedConn
			switch {
			case ov.Conn != nil:
				topicConn, err = resolveConn(*ov.Conn)
				if err != nil {
					return nil, fmt.Errorf("messaging/kafkago: topic %q: %w", logical, err)
				}
			case hasDefault:
				topicConn = base.conn
			default:
				return nil, fmt.Errorf("messaging/kafkago: topic %q: %w", logical, ErrNoBrokers)
			}
			merged, err := mergeConsumer(base, ov, false)
			if err != nil {
				return nil, fmt.Errorf("messaging/kafkago: topic %q: %w", logical, err)
			}
			merged.conn = topicConn
			merged.physicalTopic = logical
			if ov.Topic != "" {
				merged.physicalTopic = ov.Topic
			}
			topics[logical] = merged
		}
	}

	return &Receiver{
		hasDefault: hasDefault,
		def:        base,
		topics:     topics,
	}, nil
}

// resolveSubscription 查找订阅生效的消费配置与物理 topic 名。
func (r *Receiver) resolveSubscription(logical string) (resolvedConsumer, string, error) {
	if c, ok := r.topics[logical]; ok {
		return c, c.physicalTopic, nil
	}
	if !r.hasDefault {
		return resolvedConsumer{}, "", fmt.Errorf("%w: %q", ErrUnknownTopic, logical)
	}
	return r.def, logical, nil
}

// Receive 以消费组方式持续消费，直到 ctx 被取消或 handler 返回错误。
//
// 位移在消息处理成功后提交；并发时按 Key 分配 worker，并只提交每个分区"连续已处理"的前缀，
// 因此不会因为乱序完成而丢消息。停止时等待在途 handler 完成并提交最后一批位移。
func (r *Receiver) Receive(ctx context.Context, sub messaging.Subscription, handler messaging.HandlerFunc) error {
	cfg, physicalTopic, err := r.resolveSubscription(sub.Destination)
	if err != nil {
		return err
	}
	group := cfg.resolveGroup(sub.Group)
	if group == "" {
		return fmt.Errorf("%w: destination %q", ErrGroupRequired, sub.Destination)
	}
	subLogger := consumerLogger(cfg.conn.logger, physicalTopic, sub.Destination, group)
	reader, err := newReader(cfg.readerConfig(physicalTopic, group, subLogger))
	if err != nil {
		return err
	}
	defer reader.Close()

	brokers := strings.Join(cfg.conn.brokers, ",")
	return loop.Run(ctx, handler, pump(reader, sub.Destination, physicalTopic, brokers, subLogger), loop.Options{
		Concurrency:    sub.Concurrency,
		Commit:         commitFn(reader, physicalTopic, sub.Destination, group),
		Logger:         subLogger,
		DrainTimeout:   cfg.drainTimeout,
		CommitInterval: cfg.commitInterval,
	})
}

// Close 释放 Receiver 持有的资源。Receiver 不持有跨订阅的资源，这里什么都不做。
func (r *Receiver) Close() error { return nil }

func consumerLogger(base *slog.Logger, physicalTopic, logicalDest, group string) *slog.Logger {
	attrs := []any{
		slog.String("topic", physicalTopic),
		slog.String("group", group),
	}
	if logicalDest != "" && logicalDest != physicalTopic {
		attrs = append(attrs, slog.String("destination", logicalDest))
	}
	return base.With(attrs...)
}

// pump 持续拉取消息并交给消费循环派发。
func pump(reader *kafka.Reader, logicalDest, physicalTopic, brokers string, logger *slog.Logger) loop.Pump {
	return func(ctx context.Context, dispatch func(loop.Record) bool) error {
		backoff := fetchBackoffMin
		for {
			km, err := reader.FetchMessage(ctx)
			if err != nil {
				if isStopped(ctx, err) {
					return nil
				}
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
					return fmt.Errorf("messaging/kafkago: reader for %s closed unexpectedly: %w", formatTopic(physicalTopic, logicalDest), err)
				}
				// 其余错误（topic 尚未创建、加入消费组失败、网络抖动等）kafka-go 内部会自行重试，退避后继续。
				if isUnknownTopic(err) {
					logger.Warn("kafka: topic does not exist on broker, waiting for creation", "brokers", brokers, "error", err)
				} else {
					logger.Warn("kafka: fetch failed, retrying", "error", err)
				}
				if !sleepWithContext(ctx, backoff) {
					return nil
				}
				backoff = min(backoff*2, fetchBackoffMax)
				continue
			}
			backoff = fetchBackoffMin

			msg := fromKafkaMessage(logicalDest, km)
			if !dispatch(loop.Record{
				Topic:     km.Topic,
				Partition: int32(km.Partition),
				Offset:    km.Offset,
				Epoch:     -1, // kafka-go 不暴露 leader epoch
				Message:   msg,
			}) {
				return nil
			}
		}
	}
}

// commitFn 把待提交位移转换为 kafka-go 的提交请求。
//
// kafka-go 按"消息位移 + 1"提交，所以用 Next - 1 构造提交消息即可提交任意位置；
// 提交失败的分区信息 kafka-go 不会返回，统一交由 loop.Committer 重试，连续失败后放弃
// （这些消息会被重新投递）。
func commitFn(reader *kafka.Reader, physicalTopic, logicalDest, group string) loop.CommitFunc {
	return func(ctx context.Context, offsets loop.Offsets) (loop.Offsets, error) {
		msgs := make([]kafka.Message, 0, len(offsets))
		for topic, partitions := range offsets {
			for partition, offset := range partitions {
				msgs = append(msgs, kafka.Message{Topic: topic, Partition: int(partition), Offset: offset.Next - 1})
			}
		}
		if err := reader.CommitMessages(ctx, msgs...); err != nil {
			return offsets, fmt.Errorf("messaging/kafkago: commit offsets for %s (group %q): %w", formatTopic(physicalTopic, logicalDest), group, err)
		}
		return nil, nil
	}
}

// isStopped 判断拉取错误是否只是因为消费循环正在停止。
func isStopped(ctx context.Context, err error) bool {
	return ctx.Err() != nil ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

// sleepWithContext 等待 d；ctx 先被取消时返回 false。
func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
