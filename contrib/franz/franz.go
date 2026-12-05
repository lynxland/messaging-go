package franz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	kgo "github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/internal/loop"
)

const (
	// 轮询没有取到记录（例如只有错误）时的退避时间范围，避免空转。
	fetchBackoffMin = 100 * time.Millisecond
	fetchBackoffMax = 5 * time.Second
)

type senderRoute struct {
	client        *kgo.Client
	physicalTopic string
	brokers       string
}

// Sender 基于 franz-go 的客户端实现 messaging.Sender。
//
// 构造期根据 SenderConfig 预建并按连接/参数去重全部 kgo.Client，热路径并发无锁查表：
// 命中 Topics 登记的逻辑名走对应客户端与物理 topic；未命中时若有全局 Conn 则走兜底客户端，
// 否则返回 ErrUnknownTopic。
type Sender struct {
	defaultClient  *kgo.Client
	defaultBrokers string
	routes         map[string]senderRoute
	clients        []*kgo.Client

	closeOnce sync.Once
}

var _ messaging.Sender = (*Sender)(nil)

// NewSender 创建生产端并校验全部配置。
func NewSender(cfg SenderConfig) (*Sender, error) {
	hasDefault := hasConn(cfg.Conn)
	if !hasDefault && len(cfg.Topics) == 0 {
		return nil, ErrNoBrokers
	}
	base, err := resolveProducerDefault(cfg.Default)
	if err != nil {
		return nil, err
	}

	clientCache := map[clientKey]*kgo.Client{}
	var allClients []*kgo.Client
	closeAll := func() {
		for _, cl := range allClients {
			cl.Close()
		}
	}

	getClient := func(conn resolvedConn, p resolvedProducer) (*kgo.Client, error) {
		if len(p.clientOpts) == 0 && comparablePartitioner(p.partitioner) {
			if ck, ok := conn.dedupKey(); ok {
				key := clientKey{
					conn:         ck,
					acks:         p.acks,
					compression:  p.compression,
					batchBytes:   p.batchBytes,
					batchTimeout: p.batchTimeout,
					idempotent:   p.idempotent,
					partitioner:  p.partitioner,
				}
				if cl, exists := clientCache[key]; exists {
					return cl, nil
				}
				cl, err := kgo.NewClient(p.producerOpts(conn)...)
				if err != nil {
					return nil, fmt.Errorf("messaging/franz: create producer client: %w", err)
				}
				clientCache[key] = cl
				allClients = append(allClients, cl)
				return cl, nil
			}
		}
		cl, err := kgo.NewClient(p.producerOpts(conn)...)
		if err != nil {
			return nil, fmt.Errorf("messaging/franz: create producer client: %w", err)
		}
		allClients = append(allClients, cl)
		return cl, nil
	}

	var defaultConn resolvedConn
	var defaultClient *kgo.Client
	var defaultBrokers string
	if hasDefault {
		defaultConn, err = resolveConn(cfg.Conn)
		if err != nil {
			return nil, err
		}
		defaultClient, err = getClient(defaultConn, base)
		if err != nil {
			return nil, err
		}
		defaultBrokers = strings.Join(defaultConn.brokers, ",")
	}

	var routes map[string]senderRoute
	if len(cfg.Topics) > 0 {
		routes = make(map[string]senderRoute, len(cfg.Topics))
		for logical, ov := range cfg.Topics {
			if logical == "" {
				closeAll()
				return nil, fmt.Errorf("messaging/franz: logical topic name must not be empty")
			}
			var topicConn resolvedConn
			switch {
			case ov.Conn != nil:
				topicConn, err = resolveConn(*ov.Conn)
				if err != nil {
					closeAll()
					return nil, fmt.Errorf("messaging/franz: topic %q: %w", logical, err)
				}
			case hasDefault:
				topicConn = defaultConn
			default:
				closeAll()
				return nil, fmt.Errorf("messaging/franz: topic %q: %w", logical, ErrNoBrokers)
			}
			merged, err := mergeProducer(base, ov)
			if err != nil {
				closeAll()
				return nil, fmt.Errorf("messaging/franz: topic %q: %w", logical, err)
			}
			cl, err := getClient(topicConn, merged)
			if err != nil {
				closeAll()
				return nil, fmt.Errorf("messaging/franz: topic %q: %w", logical, err)
			}
			physical := logical
			if ov.Topic != "" {
				physical = ov.Topic
			}
			routes[logical] = senderRoute{
				client:        cl,
				physicalTopic: physical,
				brokers:       strings.Join(topicConn.brokers, ","),
			}
		}
	}

	return &Sender{
		defaultClient:  defaultClient,
		defaultBrokers: defaultBrokers,
		routes:         routes,
		clients:        allClients,
	}, nil
}

// Send 把消息批量写入 destination（逻辑名）。返回 nil 表示消息已按配置的 acks 级别被 broker 确认。
func (s *Sender) Send(ctx context.Context, destination string, msgs ...*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	client, physicalTopic, brokers := s.defaultClient, destination, s.defaultBrokers
	if route, ok := s.routes[destination]; ok {
		client, physicalTopic, brokers = route.client, route.physicalTopic, route.brokers
	} else if client == nil {
		return fmt.Errorf("%w: %q", ErrUnknownTopic, destination)
	}

	records := make([]*kgo.Record, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return messaging.ErrNilMessage
		}
		records[i] = toKgoRecord(physicalTopic, m)
	}

	var errs []error
	for i, result := range client.ProduceSync(ctx, records...) {
		if result.Err != nil {
			errs = append(errs, fmt.Errorf("record %d: %w", i, result.Err))
		}
	}
	if len(errs) > 0 {
		joined := errors.Join(errs...)
		if len(errs) == 1 {
			joined = errs[0]
		}
		return wrapWriteError(physicalTopic, destination, brokers, len(records), joined)
	}
	return nil
}

func wrapWriteError(physicalTopic, logicalDest, brokers string, count int, err error) error {
	target := formatTopic(physicalTopic, logicalDest)
	if isUnknownTopic(err) {
		return fmt.Errorf("messaging/franz: %s does not exist on broker %s (write %d message(s)): %w",
			target, brokers, count, err)
	}
	return fmt.Errorf("messaging/franz: write %d message(s) to %s: %w", count, target, err)
}

func formatTopic(physicalTopic, logicalDest string) string {
	if logicalDest != "" && logicalDest != physicalTopic {
		return fmt.Sprintf("topic %q (destination %q)", physicalTopic, logicalDest)
	}
	return fmt.Sprintf("topic %q", physicalTopic)
}

func isUnknownTopic(err error) bool {
	return errors.Is(err, kerr.UnknownTopicOrPartition)
}

// Close 等待在途的发送完成后关闭全部客户端。重复调用幂等，关闭后不可再发送。
func (s *Sender) Close() error {
	s.closeOnce.Do(func() {
		for _, cl := range s.clients {
			cl.Close()
		}
	})
	return nil
}

// toKgoRecord 把统一消息转换为 franz-go 记录。
func toKgoRecord(physicalTopic string, m *messaging.Message) *kgo.Record {
	rec := &kgo.Record{
		Topic:   physicalTopic,
		Value:   m.Payload,
		Headers: make([]kgo.RecordHeader, 0, len(m.Headers)),
	}
	// 空 Key 视为没有 Key：nil Key 由分区器随机选择分区，空 Key 则会固定哈希到同一分区。
	if m.Key != "" {
		rec.Key = []byte(m.Key)
	}
	for k, v := range m.Headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return rec
}

// fromKgoRecord 把 franz-go 记录转换为统一消息：Destination 保持逻辑名，真实物理 topic 写入 MetaTopic。
func fromKgoRecord(logicalDestination string, rec *kgo.Record) *messaging.Message {
	msg := &messaging.Message{
		Key:         string(rec.Key),
		Payload:     rec.Value,
		Destination: logicalDestination,
		Metadata: map[string]any{
			MetaTopic:     rec.Topic,
			MetaPartition: rec.Partition,
			MetaOffset:    rec.Offset,
			MetaTimestamp: rec.Timestamp,
		},
	}
	if len(rec.Headers) > 0 {
		msg.Headers = make(messaging.Headers, len(rec.Headers))
		for _, h := range rec.Headers {
			msg.Headers[h.Key] = string(h.Value)
		}
	}
	return msg
}

// Receiver 基于 franz-go 的客户端实现 messaging.Receiver。
//
// 每条订阅（Receive）使用独立的客户端与消费组会话，Receive 返回时客户端随之关闭。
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
				return nil, fmt.Errorf("messaging/franz: logical topic name must not be empty")
			}
			var topicConn resolvedConn
			switch {
			case ov.Conn != nil:
				topicConn, err = resolveConn(*ov.Conn)
				if err != nil {
					return nil, fmt.Errorf("messaging/franz: topic %q: %w", logical, err)
				}
			case hasDefault:
				topicConn = base.conn
			default:
				return nil, fmt.Errorf("messaging/franz: topic %q: %w", logical, ErrNoBrokers)
			}
			merged, err := mergeConsumer(base, ov, false)
			if err != nil {
				return nil, fmt.Errorf("messaging/franz: topic %q: %w", logical, err)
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
	client, err := kgo.NewClient(cfg.consumerOpts(physicalTopic, group, subLogger)...)
	if err != nil {
		return fmt.Errorf("messaging/franz: create consumer client for %s: %w", formatTopic(physicalTopic, sub.Destination), err)
	}
	defer client.Close()

	brokers := strings.Join(cfg.conn.brokers, ",")
	return loop.Run(ctx, handler, pump(client, sub.Destination, physicalTopic, brokers, subLogger), loop.Options{
		Concurrency:    sub.Concurrency,
		Commit:         commitFn(client, physicalTopic, sub.Destination, group, subLogger),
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

// pump 持续轮询记录并交给消费循环派发。
func pump(client *kgo.Client, logicalDest, physicalTopic, brokers string, logger *slog.Logger) loop.Pump {
	return func(ctx context.Context, dispatch func(loop.Record) bool) error {
		backoff := fetchBackoffMin
		for {
			fetches := client.PollFetches(ctx)
			if ctx.Err() != nil {
				return nil
			}
			if fetches.IsClientClosed() {
				return fmt.Errorf("messaging/franz: client for %s closed unexpectedly: %w", formatTopic(physicalTopic, logicalDest), kgo.ErrClientClosed)
			}
			// ctx 已取消时 PollFetches 会返回带 context 错误的空结果，上面已经处理；
			// 其余分区级错误（topic 尚未创建、权限、会话丢失等）franz-go 内部会自行重试，这里只记录。
			fetches.EachError(func(topic string, partition int32, err error) {
				attrs := make([]any, 0, 8)
				if topic != "" && topic != physicalTopic {
					attrs = append(attrs, "topic", topic)
				}
				attrs = append(attrs, "partition", partition)
				if isUnknownTopic(err) {
					attrs = append(attrs, "brokers", brokers, "error", err)
					logger.Warn("kafka: topic does not exist on broker, waiting for creation", attrs...)
					return
				}
				attrs = append(attrs, "error", err)
				logger.Warn("kafka: fetch error", attrs...)
			})

			if fetches.Empty() {
				// 没有取到记录：退避后再轮询，避免因为持续的错误而空转。
				if !sleepWithContext(ctx, backoff) {
					return nil
				}
				backoff = min(backoff*2, fetchBackoffMax)
				continue
			}
			backoff = fetchBackoffMin

			stopped := false
			fetches.EachPartition(func(p kgo.FetchTopicPartition) {
				for _, rec := range p.Records {
					if stopped || !dispatch(toRecord(p.Topic, logicalDest, rec)) {
						stopped = true
						return
					}
				}
			})
			if stopped {
				return nil
			}
		}
	}
}

func toRecord(physicalTopic, logicalDest string, rec *kgo.Record) loop.Record {
	return loop.Record{
		Topic:     physicalTopic,
		Partition: rec.Partition,
		Offset:    rec.Offset,
		Epoch:     rec.LeaderEpoch,
		Message:   fromKgoRecord(logicalDest, rec),
	}
}

// commitFn 同步提交一批位移。
//
// franz-go 会返回每个分区的错误码。某个分区提交失败（通常是重平衡后它已不属于本成员，
// 或者 topic 已被删除）时放弃该分区的位移并记录日志：这些消息尚未确认，之后会被重新投递；
// 整个请求失败时则全部返回给 loop.Committer 重试。
func commitFn(client *kgo.Client, physicalTopic, logicalDest, group string, logger *slog.Logger) loop.CommitFunc {
	return func(ctx context.Context, offsets loop.Offsets) (loop.Offsets, error) {
		req := make(map[string]map[int32]kgo.EpochOffset, len(offsets))
		for topic, partitions := range offsets {
			m := make(map[int32]kgo.EpochOffset, len(partitions))
			for partition, offset := range partitions {
				m[partition] = kgo.EpochOffset{Epoch: offset.Epoch, Offset: offset.Next}
			}
			req[topic] = m
		}

		var reqErr error
		client.CommitOffsetsSync(ctx, req, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
			if err != nil {
				reqErr = err
				return
			}
			for _, t := range resp.Topics {
				for _, p := range t.Partitions {
					if p.ErrorCode == 0 {
						continue
					}
					attrs := make([]any, 0, 6)
					if t.Topic != "" && t.Topic != physicalTopic {
						attrs = append(attrs, "topic", t.Topic)
					}
					attrs = append(attrs, "partition", p.Partition, "error", kerr.ErrorForCode(p.ErrorCode))
					logger.Warn("kafka: dropping uncommitted offsets of a partition; these messages will be redelivered", attrs...)
				}
			}
		})
		if reqErr != nil {
			return offsets, fmt.Errorf("messaging/franz: commit offsets for %s (group %q): %w", formatTopic(physicalTopic, logicalDest), group, reqErr)
		}
		return nil, nil
	}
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
