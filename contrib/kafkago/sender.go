package kafkago

import (
	"context"
	"errors"
	"fmt"
	"sync"

	kafka "github.com/segmentio/kafka-go"

	"github.com/lynxland/messaging-go"
)

type senderRoute struct {
	writer        *kafka.Writer
	physicalTopic string
}

// Sender 基于 kafka-go 的 Writer 实现 messaging.Sender。
//
// 构造期根据 SenderConfig 预建并按连接/参数去重全部 Writer，热路径并发无锁查表：
// 命中 Topics 登记的逻辑名走对应 Writer 与物理 topic；未命中时若有全局 Conn 则走兜底 Writer，
// 否则返回 ErrUnknownTopic。Writer 以字面量构造，kafka-go 的 Writer.Close 不会关闭
// 它们共用的 Transport，所以 Transport 由 Sender 自己持有并在 Close 时一并关闭。
type Sender struct {
	defaultWriter *kafka.Writer
	routes        map[string]senderRoute
	writers       []*kafka.Writer
	transports    []*kafka.Transport

	closeOnce sync.Once
	closeErr  error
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

	// 构造中途失败时回收已经创建的 Writer 与 Transport，避免连接池与后台 goroutine 泄漏。
	var allWriters []*kafka.Writer
	var allTransports []*kafka.Transport
	closeAll := func() {
		for _, w := range allWriters {
			_ = w.Close()
		}
		for _, tr := range allTransports {
			tr.CloseIdleConnections()
		}
	}
	constructed := false
	defer func() {
		if !constructed {
			closeAll()
		}
	}()

	transports := map[connKey]*kafka.Transport{}
	getTransport := func(conn resolvedConn) *kafka.Transport {
		if k, ok := conn.dedupKey(); ok {
			if tr, exists := transports[k]; exists {
				return tr
			}
			tr := conn.newTransport()
			transports[k] = tr
			allTransports = append(allTransports, tr)
			return tr
		}
		tr := conn.newTransport()
		allTransports = append(allTransports, tr)
		return tr
	}

	writerCache := map[writerKey]*kafka.Writer{}
	getWriter := func(conn resolvedConn, p resolvedProducer) *kafka.Writer {
		if p.configure == nil && comparablePartitioner(p.partitioner) {
			if ck, ok := conn.dedupKey(); ok {
				wk := writerKey{
					conn:         ck,
					acks:         p.acks,
					compression:  p.compression,
					batchSize:    p.batchSize,
					batchBytes:   p.batchBytes,
					batchTimeout: p.batchTimeout,
					partitioner:  p.partitioner,
				}
				if w, exists := writerCache[wk]; exists {
					return w
				}
				w := p.newWriter(conn, getTransport(conn))
				writerCache[wk] = w
				allWriters = append(allWriters, w)
				return w
			}
		}
		w := p.newWriter(conn, getTransport(conn))
		allWriters = append(allWriters, w)
		return w
	}

	var defaultConn resolvedConn
	var defaultWriter *kafka.Writer
	if hasDefault {
		defaultConn, err = resolveConn(cfg.Conn)
		if err != nil {
			return nil, err
		}
		defaultWriter = getWriter(defaultConn, base)
	}

	var routes map[string]senderRoute
	if len(cfg.Topics) > 0 {
		routes = make(map[string]senderRoute, len(cfg.Topics))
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
				topicConn = defaultConn
			default:
				return nil, fmt.Errorf("messaging/kafkago: topic %q: %w", logical, ErrNoBrokers)
			}
			merged, err := mergeProducer(base, ov)
			if err != nil {
				return nil, fmt.Errorf("messaging/kafkago: topic %q: %w", logical, err)
			}
			physical := logical
			if ov.Topic != "" {
				physical = ov.Topic
			}
			routes[logical] = senderRoute{
				writer:        getWriter(topicConn, merged),
				physicalTopic: physical,
			}
		}
	}

	s := &Sender{
		defaultWriter: defaultWriter,
		routes:        routes,
		writers:       allWriters,
		transports:    allTransports,
	}
	constructed = true
	return s, nil
}

// Send 把消息批量写入 destination（逻辑名）。返回 nil 表示消息已按配置的 acks 级别被 broker 确认。
func (s *Sender) Send(ctx context.Context, destination string, msgs ...*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	writer, physicalTopic := s.defaultWriter, destination
	if route, ok := s.routes[destination]; ok {
		writer, physicalTopic = route.writer, route.physicalTopic
	} else if writer == nil {
		return fmt.Errorf("%w: %q", ErrUnknownTopic, destination)
	}

	records := make([]kafka.Message, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return messaging.ErrNilMessage
		}
		records[i] = toKafkaMessage(physicalTopic, m)
	}
	if err := writer.WriteMessages(ctx, records...); err != nil {
		return wrapWriteError(physicalTopic, destination, writer.Addr.String(), len(records), err)
	}
	return nil
}

func wrapWriteError(physicalTopic, logicalDest, brokers string, count int, err error) error {
	target := formatTopic(physicalTopic, logicalDest)
	if isUnknownTopic(err) {
		return fmt.Errorf("messaging/kafkago: %s does not exist on broker %s (write %d message(s)): %w",
			target, brokers, count, err)
	}
	return fmt.Errorf("messaging/kafkago: write %d message(s) to %s: %w", count, target, err)
}

func formatTopic(physicalTopic, logicalDest string) string {
	if logicalDest != "" && logicalDest != physicalTopic {
		return fmt.Sprintf("topic %q (destination %q)", physicalTopic, logicalDest)
	}
	return fmt.Sprintf("topic %q", physicalTopic)
}

func isUnknownTopic(err error) bool {
	if errors.Is(err, kafka.UnknownTopicOrPartition) {
		return true
	}
	var writeErrs kafka.WriteErrors
	if errors.As(err, &writeErrs) {
		for _, e := range writeErrs {
			if errors.Is(e, kafka.UnknownTopicOrPartition) {
				return true
			}
		}
	}
	return false
}

// Close 刷新尚未发出的批次并关闭全部 Writer，然后关闭它们共用的 Transport。
// 重复调用幂等，关闭后不可再发送。
func (s *Sender) Close() error {
	s.closeOnce.Do(func() {
		var errs []error
		for _, w := range s.writers {
			if err := w.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		for _, tr := range s.transports {
			tr.CloseIdleConnections()
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

// toKafkaMessage 把统一消息转换为 kafka-go 消息。
func toKafkaMessage(physicalTopic string, m *messaging.Message) kafka.Message {
	km := kafka.Message{
		Topic:   physicalTopic,
		Value:   m.Payload,
		Headers: make([]kafka.Header, 0, len(m.Headers)),
	}
	// 空 Key 视为没有 Key：kafka-go 对 nil Key 随机选择分区，对空 Key 则会固定哈希到同一分区。
	if m.Key != "" {
		km.Key = []byte(m.Key)
	}
	for k, v := range m.Headers {
		km.Headers = append(km.Headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return km
}

// fromKafkaMessage 把 kafka-go 消息转换为统一消息：Destination 保持逻辑名，真实物理 topic 写入 MetaTopic。
func fromKafkaMessage(logicalDestination string, m kafka.Message) *messaging.Message {
	msg := &messaging.Message{
		Key:         string(m.Key),
		Payload:     m.Value,
		Destination: logicalDestination,
		Metadata: map[string]any{
			MetaTopic:     m.Topic,
			MetaPartition: int32(m.Partition),
			MetaOffset:    m.Offset,
			MetaTimestamp: m.Time,
		},
	}
	if len(m.Headers) > 0 {
		msg.Headers = make(messaging.Headers, len(m.Headers))
		for _, h := range m.Headers {
			msg.Headers[h.Key] = string(h.Value)
		}
	}
	return msg
}

// newReader 创建 Reader，并把 kafka-go 对非法配置的 panic 转换为 error。
func newReader(cfg kafka.ReaderConfig) (reader *kafka.Reader, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("messaging/kafkago: invalid reader config: %v", r)
		}
	}()
	return kafka.NewReader(cfg), nil
}
