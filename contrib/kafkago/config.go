// Package kafkago 基于 github.com/segmentio/kafka-go 实现 Kafka 引擎，
// 提供 messaging.Sender 与 messaging.Receiver。
//
// 与之并列的 franz 包基于 twmb/franz-go 提供同样的能力，两者的配置结构、枚举与
// 消息元数据保持对称，业务代码只需替换构造即可在两个驱动之间切换。
//
// 配置模型：
//   - 业务代码只使用逻辑目的地名，不接触底层引擎参数；
//   - SenderConfig / ReceiverConfig 均由 Conn（全局集群兜底）+ Default（全局参数兜底）+
//     Topics（按逻辑 topic 覆写物理 Topic / Group / Conn / 批处理或提交参数）三部分构成；
//   - Conn 与 Default 均可留空：留空时仅允许访问 Topics 中显式登记的逻辑 topic，且每个条目需提供 Conn；
//   - 连接参数相同的不同条目自动共享底层 Transport 与（配置相同时）Writer。
//
// 默认行为：
//   - 生产端按 Key 做 Murmur2 哈希分区（与 Java 客户端一致；可用 ProducerConfig.Partitioner 更换），
//     acks=all，BatchSize=100，BatchTimeout=1ms；
//   - 消费端必须指定消费组（Topics[logical].Group > Subscribe WithGroup > Default.Group），
//     新消费组从最新位置开始，位移在消息处理成功后同步提交（CommitInterval=0）；
//   - 并发消费时按 Key 分配 worker，相同 Key 保持顺序（见 messaging.Subscription.Concurrency）；
//   - Receiver.Lag 查询消费组在各分区上的滞后量，供监控采集使用。
package kafkago

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"time"

	kafkacommon "github.com/lynxland/messaging-go/contrib/kafkacommon"

	kafka "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"
)

// 与 franz 包共享的类型：在两个驱动之间切换时无需修改业务代码。
type (
	// Acks 是生产端等待确认的级别。零值表示未设置（继承全局或默认 RequireAll）。
	Acks = kafkacommon.Acks
	// Compression 是消息压缩算法。零值表示未设置（继承全局或默认 NoCompression）。
	Compression = kafkacommon.Compression
	// StartOffset 决定消费组没有已提交位移时从哪里开始消费。零值表示未设置（继承全局或默认 StartAtLatest）。
	StartOffset = kafkacommon.StartOffset
	// SCRAMAlgorithm 是 SCRAM 认证使用的哈希算法。
	SCRAMAlgorithm = kafkacommon.SCRAMAlgorithm
	// Partitioner 决定有 Key 的消息落在哪个分区，见 ProducerConfig.Partitioner。
	Partitioner = kafkacommon.Partitioner
	// FuncPartitioner 把函数适配为 Partitioner。
	FuncPartitioner = kafkacommon.FuncPartitioner
	// PartitionLag 是单个分区的消费滞后量，见 Receiver.Lag。
	PartitionLag = kafkacommon.PartitionLag
)

const (
	// RequireAll 等待全部 ISR 副本确认（默认，等价于 Kafka 的 acks=-1）。
	RequireAll = kafkacommon.RequireAll
	// RequireOne 仅等待 leader 副本确认（acks=1）。
	RequireOne = kafkacommon.RequireOne
	// RequireNone 不等待确认（acks=0）。
	RequireNone = kafkacommon.RequireNone

	// NoCompression 不压缩（默认）。
	NoCompression = kafkacommon.NoCompression
	// Gzip 使用 gzip。
	Gzip = kafkacommon.Gzip
	// Snappy 使用 snappy。
	Snappy = kafkacommon.Snappy
	// Lz4 使用 lz4。
	Lz4 = kafkacommon.Lz4
	// Zstd 使用 zstd。
	Zstd = kafkacommon.Zstd

	// StartAtLatest 从最新位置开始（默认，等价于 Java 客户端的 auto.offset.reset=latest）。
	StartAtLatest = kafkacommon.StartAtLatest
	// StartAtEarliest 从最早位置开始（earliest）。
	StartAtEarliest = kafkacommon.StartAtEarliest

	// CommitImmediate 在 topic 级覆盖配置中用于显式覆写回"推进即提交"（CommitInterval = 0）。
	CommitImmediate = kafkacommon.CommitImmediate

	// SCRAMSHA256 使用 SCRAM-SHA-256 认证。
	SCRAMSHA256 = kafkacommon.SCRAMSHA256
	// SCRAMSHA512 使用 SCRAM-SHA-512 认证。
	SCRAMSHA512 = kafkacommon.SCRAMSHA512

	// MetaTopic 是 Metadata 中真实物理 Kafka topic 名（string）的键。
	MetaTopic = kafkacommon.MetaTopic
	// MetaPartition 是 Metadata 中分区号（int32）的键。
	MetaPartition = kafkacommon.MetaPartition
	// MetaOffset 是 Metadata 中位移（int64）的键。
	MetaOffset = kafkacommon.MetaOffset
	// MetaTimestamp 是 Metadata 中写入时间（time.Time）的键。
	MetaTimestamp = kafkacommon.MetaTimestamp

	// NoCommittedOffset 表示分区在所查询的消费组下从未提交过位移。
	NoCommittedOffset = kafkacommon.NoCommittedOffset
)

var (
	// Topic 返回消息实际来自的物理 Kafka topic 名。
	Topic = kafkacommon.Topic
	// Partition 返回消息所在的分区号。
	Partition = kafkacommon.Partition
	// Offset 返回消息的位移。
	Offset = kafkacommon.Offset
	// Timestamp 返回消息写入 Kafka 的时间。
	Timestamp = kafkacommon.Timestamp
)

var (
	// Murmur2 是默认的分区算法：对 Key 做 Murmur2 哈希，与 Java 客户端一致，相同 Key 始终落在同一分区。
	Murmur2 = kafkacommon.Murmur2
	// FNV1a 对 Key 做 FNV-1a 哈希，与 sarama 的 HashPartitioner 一致。
	FNV1a = kafkacommon.FNV1a
)

var (
	// ErrNoBrokers 表示没有配置任何 broker 地址。
	ErrNoBrokers = errors.New("messaging/kafkago: at least one broker is required")
	// ErrGroupRequired 表示 Kafka 订阅没有指定消费组。
	ErrGroupRequired = errors.New("messaging/kafkago: consumer group is required")
	// ErrUnknownTopic 表示没有全局默认集群兜底，且逻辑 topic 未在 Topics 中登记。
	ErrUnknownTopic = errors.New("messaging/kafkago: unknown topic")
)

const (
	defaultDialTimeout  = 10 * time.Second
	defaultDrainTimeout = 30 * time.Second
	defaultBatchSize    = 100
	defaultBatchBytes   = int64(1 << 20) // 1MB
	defaultMinBytes     = 1              // 1B
	defaultMaxBytes     = 10 << 20       // 10MB
	// defaultMaxWait 与 Java 客户端的 fetch.max.wait.ms 默认值一致。kafka-go 自身的默认值是 10s，
	// 会让停止时的等待变慢（需要等在途的长轮询返回），也推高了新消息的到达延迟。
	defaultMaxWait = 500 * time.Millisecond
	// defaultBatchTimeout 是发送前攒批的最长等待时间。kafka-go 的 Writer 只有在攒满一批
	// 或 BatchTimeout 到期时才发送，同步 Send 会一直等到那一刻；它自身的默认值是 1s，
	// 等于让每次不足一批的发送都白等近 1 秒。kafka-go 把 0 当作 1s，1ms 是最接近
	// Java 客户端默认 linger.ms=0 的取值，也与 franz 驱动（默认不攒批）一致。
	defaultBatchTimeout = time.Millisecond
)

// ConnConfig 描述一个 Kafka 集群的连接与认证参数，可在 SenderConfig 与 ReceiverConfig 间复用。
type ConnConfig struct {
	// Brokers 是 Kafka 集群地址列表。
	Brokers []string
	// ClientID 是客户端 ID，会出现在 broker 端的连接与请求信息中。
	ClientID string
	// TLS 是 TLS 配置；为 nil 时不启用 TLS。
	TLS *tls.Config
	// SASL 是 SASL 认证机制；简单场景可使用 PlainAuth / SCRAMAuth 构造。
	SASL sasl.Mechanism
	// DialTimeout 是连接 broker 的超时时间，0 时默认 10s。
	DialTimeout time.Duration
	// Logger 是日志记录器，nil 时默认 slog.Default()。
	// 驱动内部的常规日志映射为 Debug 级别，错误日志映射为 Warn 级别。
	Logger *slog.Logger
}

// PlainAuth 构造 PLAIN 认证机制（用户名密码明文传输，请配合 TLS 使用）。
func PlainAuth(username, password string) sasl.Mechanism {
	return plain.Mechanism{Username: username, Password: password}
}

// SCRAMAuth 构造 SCRAM 认证机制，algorithm 取 SCRAMSHA256 或 SCRAMSHA512。
func SCRAMAuth(username, password string, algorithm SCRAMAlgorithm) (sasl.Mechanism, error) {
	var algo scram.Algorithm
	switch algorithm {
	case SCRAMSHA256:
		algo = scram.SHA256
	case SCRAMSHA512:
		algo = scram.SHA512
	default:
		return nil, fmt.Errorf("messaging/kafkago: SCRAM auth: unknown algorithm %d", algorithm)
	}
	mechanism, err := scram.Mechanism(algo, username, password)
	if err != nil {
		return nil, fmt.Errorf("messaging/kafkago: SCRAM auth: %w", err)
	}
	return mechanism, nil
}

// ProducerConfig 描述生产端的发送参数，由 SenderConfig.Default（全局兜底）与
// SenderConfig.Topics（按逻辑 topic 覆写）共用。零值字段表示未设置（继承全局或库默认）。
type ProducerConfig struct {
	// Topic 是真实物理 topic 名，仅在 SenderConfig.Topics 中有效；为空时使用逻辑名。
	Topic string
	// Conn 覆盖该 topic 使用的集群连接，仅在 SenderConfig.Topics 中有效；为 nil 时复用全局 Conn。
	Conn *ConnConfig

	// Acks 等待确认级别，默认 RequireAll。
	Acks Acks
	// Compression 消息压缩算法，默认 NoCompression。
	Compression Compression
	// BatchSize 触发发送的单批最大消息条数，默认 100。
	BatchSize int
	// BatchBytes 触发发送的单批最大字节数，默认 1MB。
	BatchBytes int64
	// BatchTimeout 发送前攒批的最长等待时间，默认 1ms。
	BatchTimeout time.Duration
	// Partitioner 决定有 Key 的消息落在哪个分区，nil 表示未设置（继承全局或默认 Murmur2，与 Java 客户端一致）。
	// 内置算法见 Murmur2 / FNV1a；自定义算法用 FuncPartitioner 包装一个函数，或实现 Partitioner 接口。
	//
	// 无 Key 的消息不交给内置算法，仍由 kafka-go 随机选择分区；自定义实现会对每条消息调用（无 Key 时 key 为 nil），
	// 返回值越界时按取模归一。自定义实现必须并发安全，并且只由 Key 决定结果：同一个 Key 必须始终落在同一个分区，
	// 否则会失去顺序。使用函数形式的分区器时，该 topic 不与其他 topic 共享 Writer。
	Partitioner Partitioner
	// Configure 提供底层 kafka-go Writer 的直接修改入口，在内置字段之后调用。
	// 若全局与 topic 均设置了 Configure，按"先全局、后 topic"的顺序依次调用。
	Configure func(*kafka.Writer)
}

// SenderConfig 配置生产端。
//
// Conn 与 Default 均可留空：
//   - Conn 非空时作为全局兜底集群，未在 Topics 中登记的逻辑 topic 走 Conn + Default；
//   - Conn 留空时必须配置 Topics，且每个条目都必须指定自己的 Conn；访问未登记的逻辑 topic 会返回 ErrUnknownTopic。
type SenderConfig struct {
	Conn    ConnConfig
	Default ProducerConfig
	Topics  map[string]ProducerConfig
}

// ConsumerConfig 描述消费端的拉取与提交参数，由 ReceiverConfig.Default（全局兜底）与
// ReceiverConfig.Topics（按逻辑 topic 覆写）共用。零值字段表示未设置（继承全局或库默认）。
type ConsumerConfig struct {
	// Topic 是真实物理 topic 名，仅在 ReceiverConfig.Topics 中有效；为空时使用逻辑名。
	Topic string
	// Group 是消费组名。解析优先级：Topics[logical].Group > Subscribe 的 WithGroup > Default.Group。
	Group string
	// Conn 覆盖该 topic 使用的集群连接，仅在 ReceiverConfig.Topics 中有效；为 nil 时复用全局 Conn。
	Conn *ConnConfig

	// StartOffset 决定消费组没有已提交位移时从哪里开始消费，默认 StartAtLatest。
	StartOffset StartOffset
	// CommitInterval 是位移提交周期。0（默认）表示连续已处理前缀推进即刻同步提交；
	// 大于 0 时按固定周期批量提交（停止时 Flush 仍会立即同步提交剩余位移）。
	// 在 Topics 中覆写全局正值回立即提交时，请使用 CommitImmediate。
	CommitInterval time.Duration
	// MaxWait 是 broker 在没有足够数据时最长等待多久再响应拉取请求，默认 500ms。
	MaxWait time.Duration
	// MinBytes 是单次拉取期望的最小字节数，默认 1。
	MinBytes int
	// MaxBytes 是单次拉取允许的最大字节数，默认 10MB。
	MaxBytes int
	// DrainTimeout 是停止时等待在途 handler 的最长时间，默认 30s。
	DrainTimeout time.Duration
	// DisableWatchPartitionChanges 关闭 topic 分区数变化自动重平衡（默认 false 即开启）。
	DisableWatchPartitionChanges bool
	// Configure 提供底层 kafka-go ReaderConfig 的直接修改入口，在内置字段之后调用。
	// 若全局与 topic 均设置了 Configure，按"先全局、后 topic"的顺序依次调用。
	Configure func(*kafka.ReaderConfig)
}

// ReceiverConfig 配置消费端。
//
// Conn 与 Default 均可留空：
//   - Conn 非空时作为全局兜底集群，未在 Topics 中登记的逻辑 topic 走 Conn + Default；
//   - Conn 留空时必须配置 Topics，且每个条目都必须指定自己的 Conn；订阅未登记的逻辑 topic 会返回 ErrUnknownTopic。
type ReceiverConfig struct {
	Conn    ConnConfig
	Default ConsumerConfig
	Topics  map[string]ConsumerConfig
}

// resolvedConn 是规范化后的连接配置。
type resolvedConn struct {
	brokers     []string
	clientID    string
	tls         *tls.Config
	sasl        sasl.Mechanism
	dialTimeout time.Duration
	logger      *slog.Logger
	rawLogger   *slog.Logger // 未加 kafka_driver 属性前的 logger 指针，用于去重比较
}

// connKey 用于在多个条目之间按值识别等价的集群连接，以共享底层 Transport / Writer。
type connKey struct {
	brokers     string
	clientID    string
	tls         *tls.Config
	sasl        any
	dialTimeout time.Duration
	logger      *slog.Logger
}

func resolveConn(c ConnConfig) (resolvedConn, error) {
	if len(c.Brokers) == 0 {
		return resolvedConn{}, ErrNoBrokers
	}
	for _, b := range c.Brokers {
		if b == "" {
			return resolvedConn{}, fmt.Errorf("messaging/kafkago: broker address must not be empty")
		}
	}
	if c.DialTimeout < 0 {
		return resolvedConn{}, fmt.Errorf("messaging/kafkago: dial timeout must not be negative, got %s", c.DialTimeout)
	}
	dialTimeout := c.DialTimeout
	if dialTimeout == 0 {
		dialTimeout = defaultDialTimeout
	}
	rawLogger := c.Logger
	logger := rawLogger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With(slog.String("kafka_driver", "kafkago"))

	return resolvedConn{
		brokers:     append([]string(nil), c.Brokers...),
		clientID:    c.ClientID,
		tls:         c.TLS,
		sasl:        c.SASL,
		dialTimeout: dialTimeout,
		logger:      logger,
		rawLogger:   rawLogger,
	}, nil
}

// dedupKey 返回用于共享底层资源的可比较键；若 SASL 实现本身不可比较则返回 false。
func (c resolvedConn) dedupKey() (connKey, bool) {
	var saslKey any
	if c.sasl != nil {
		t := reflect.TypeOf(c.sasl)
		if t == nil || !t.Comparable() {
			return connKey{}, false
		}
		saslKey = c.sasl
	}
	sorted := append([]string(nil), c.brokers...)
	slices.Sort(sorted)
	return connKey{
		brokers:     strings.Join(sorted, "\x00"),
		clientID:    c.clientID,
		tls:         c.tls,
		sasl:        saslKey,
		dialTimeout: c.dialTimeout,
		logger:      c.rawLogger,
	}, true
}

func (c resolvedConn) newTransport() *kafka.Transport {
	return &kafka.Transport{
		ClientID:    c.clientID,
		TLS:         c.tls,
		SASL:        c.sasl,
		DialTimeout: c.dialTimeout,
	}
}

// dialer 构造带 TLS / SASL 的拨号器。总是创建独立实例，不使用 kafka-go 的全局 DefaultDialer。
func (c resolvedConn) dialer() *kafka.Dialer {
	return &kafka.Dialer{
		Timeout:       c.dialTimeout,
		DualStack:     true,
		TLS:           c.tls,
		SASLMechanism: c.sasl,
		ClientID:      c.clientID,
	}
}

func hasConn(c ConnConfig) bool {
	return len(c.Brokers) > 0
}

// resolvedProducer 是填充默认值、合并覆盖并校验后的生产参数。
type resolvedProducer struct {
	acks         Acks
	compression  Compression
	batchSize    int
	batchBytes   int64
	batchTimeout time.Duration
	partitioner  Partitioner
	configure    func(*kafka.Writer)
}

type writerKey struct {
	conn         connKey
	acks         Acks
	compression  Compression
	batchSize    int
	batchBytes   int64
	batchTimeout time.Duration
	partitioner  Partitioner
}

func resolveProducerDefault(p ProducerConfig) (resolvedProducer, error) {
	if p.Topic != "" {
		return resolvedProducer{}, fmt.Errorf("messaging/kafkago: Default.Topic must be empty (set physical topic in Topics)")
	}
	if p.Conn != nil {
		return resolvedProducer{}, fmt.Errorf("messaging/kafkago: Default.Conn must be nil (set default cluster in SenderConfig.Conn)")
	}
	base := resolvedProducer{
		acks:         RequireAll,
		compression:  NoCompression,
		batchSize:    defaultBatchSize,
		batchBytes:   defaultBatchBytes,
		batchTimeout: defaultBatchTimeout,
	}
	return mergeProducer(base, p)
}

func mergeProducer(base resolvedProducer, ov ProducerConfig) (resolvedProducer, error) {
	out := base
	if ov.Acks != 0 {
		if err := validateAcks(ov.Acks); err != nil {
			return resolvedProducer{}, err
		}
		out.acks = ov.Acks
	}
	if ov.Compression != 0 {
		if err := validateCompression(ov.Compression); err != nil {
			return resolvedProducer{}, err
		}
		out.compression = ov.Compression
	}
	if ov.BatchSize < 0 {
		return resolvedProducer{}, fmt.Errorf("messaging/kafkago: batch size must be positive, got %d", ov.BatchSize)
	}
	if ov.BatchSize > 0 {
		out.batchSize = ov.BatchSize
	}
	if ov.BatchBytes < 0 {
		return resolvedProducer{}, fmt.Errorf("messaging/kafkago: batch bytes must be positive, got %d", ov.BatchBytes)
	}
	if ov.BatchBytes > 0 {
		out.batchBytes = ov.BatchBytes
	}
	if ov.BatchTimeout < 0 {
		return resolvedProducer{}, fmt.Errorf("messaging/kafkago: batch timeout must be positive, got %s", ov.BatchTimeout)
	}
	if ov.BatchTimeout > 0 {
		out.batchTimeout = ov.BatchTimeout
	}
	if ov.Partitioner != nil {
		out.partitioner = ov.Partitioner
	}
	out.configure = chainFunc(base.configure, ov.Configure)
	return out, nil
}

func (p resolvedProducer) newWriter(conn resolvedConn, transport *kafka.Transport) *kafka.Writer {
	w := &kafka.Writer{
		Addr: kafka.TCP(conn.brokers...),
		// 未设置分区器时用 kafka-go 的 Murmur2Balancer：它与 Java 客户端一致，保证相同 Key 落到相同分区。
		Balancer:     p.balancer(),
		BatchSize:    p.batchSize,
		BatchBytes:   p.batchBytes,
		BatchTimeout: p.batchTimeout,
		RequiredAcks: acksToKafka(p.acks),
		Compression:  compressionToKafka(p.compression),
		Transport:    transport,
		Logger:       kafkaLogger{conn.logger, slog.LevelDebug},
		ErrorLogger:  kafkaLogger{conn.logger, slog.LevelWarn},
	}
	if p.configure != nil {
		p.configure(w)
	}
	return w
}

// balancer 把分区器配置映射为 kafka-go 的 Balancer。
//
// 未设置时直接用 kafka-go 自带的 Murmur2，保持驱动原有行为。显式设置的分区器统一经
// kafkacommon.Partitioner 计算，两个 Kafka 驱动因此得到完全相同的结果。
func (p resolvedProducer) balancer() kafka.Balancer {
	if p.partitioner == nil {
		return &kafka.Murmur2Balancer{}
	}
	return &partitionerBalancer{partitioner: p.partitioner, keyless: &kafka.Murmur2Balancer{}}
}

// partitionerBalancer 把 kafkacommon.Partitioner 适配为 kafka.Balancer。
//
// 有 Key 的消息交给分区器。无 Key 的消息不交给内置算法（保持 kafka-go 随机选择分区的行为），
// 自定义实现则会收到 key 为 nil 的调用，由它决定落点。
type partitionerBalancer struct {
	partitioner Partitioner
	keyless     kafka.Balancer
}

// Balance 实现 kafka.Balancer。kafka-go 要求 Balancer 并发安全：内置算法无状态，
// 自定义实现的并发安全由实现方保证。
func (b *partitionerBalancer) Balance(msg kafka.Message, partitions ...int) int {
	if len(partitions) == 0 {
		return 0
	}
	if msg.Key == nil && kafkacommon.IsBuiltin(b.partitioner) {
		return b.keyless.Balance(msg, partitions...)
	}
	n := len(partitions)
	return partitions[kafkacommon.NormalizePartition(b.partitioner.Partition(msg.Key, n), n)]
}

// comparablePartitioner 判断分区器能否参与 Writer 的共享键：nil 与可比较类型的值可以；
// 函数等不可比较的实现不行，带这类分区器的 topic 一律独占 Writer（与设置 Configure 时一致）。
func comparablePartitioner(p Partitioner) bool {
	if p == nil {
		return true
	}
	t := reflect.TypeOf(p)
	return t != nil && t.Comparable()
}

// resolvedConsumer 是填充默认值、合并覆盖并校验后的消费参数。
type resolvedConsumer struct {
	conn                         resolvedConn
	physicalTopic                string // 仅 Topics 条目有值；默认模板中为空
	explicitGroup                string // 仅 Topics 条目有值，优先于 Subscribe.Group
	defaultGroup                 string // Default.Group，低于 Subscribe.Group
	startOffset                  StartOffset
	commitInterval               time.Duration
	maxWait                      time.Duration
	minBytes                     int
	maxBytes                     int
	drainTimeout                 time.Duration
	disableWatchPartitionChanges bool
	configure                    func(*kafka.ReaderConfig)
}

func resolveConsumerDefault(c ConsumerConfig) (resolvedConsumer, error) {
	if c.Topic != "" {
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: Default.Topic must be empty (set physical topic in Topics)")
	}
	if c.Conn != nil {
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: Default.Conn must be nil (set default cluster in ReceiverConfig.Conn)")
	}
	base := resolvedConsumer{
		defaultGroup:   c.Group,
		startOffset:    StartAtLatest,
		commitInterval: 0,
		maxWait:        defaultMaxWait,
		minBytes:       defaultMinBytes,
		maxBytes:       defaultMaxBytes,
		drainTimeout:   defaultDrainTimeout,
	}
	return mergeConsumer(base, c, true)
}

func mergeConsumer(base resolvedConsumer, ov ConsumerConfig, isDefault bool) (resolvedConsumer, error) {
	out := base
	if !isDefault && ov.Group != "" {
		out.explicitGroup = ov.Group
	}
	if ov.StartOffset != 0 {
		if err := validateStartOffset(ov.StartOffset); err != nil {
			return resolvedConsumer{}, err
		}
		out.startOffset = ov.StartOffset
	}
	switch {
	case ov.CommitInterval == CommitImmediate:
		out.commitInterval = 0
	case ov.CommitInterval < 0:
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: commit interval must be non-negative or CommitImmediate, got %s", ov.CommitInterval)
	case ov.CommitInterval > 0:
		out.commitInterval = ov.CommitInterval
	}
	if ov.MaxWait < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: max wait must be positive, got %s", ov.MaxWait)
	}
	if ov.MaxWait > 0 {
		out.maxWait = ov.MaxWait
	}
	if ov.MinBytes < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: min bytes must be positive, got %d", ov.MinBytes)
	}
	if ov.MinBytes > 0 {
		out.minBytes = ov.MinBytes
	}
	if ov.MaxBytes < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: max bytes must be positive, got %d", ov.MaxBytes)
	}
	if ov.MaxBytes > 0 {
		out.maxBytes = ov.MaxBytes
	}
	if out.minBytes > out.maxBytes {
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: min bytes (%d) must not exceed max bytes (%d)", out.minBytes, out.maxBytes)
	}
	if ov.DrainTimeout < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/kafkago: drain timeout must be positive, got %s", ov.DrainTimeout)
	}
	if ov.DrainTimeout > 0 {
		out.drainTimeout = ov.DrainTimeout
	}
	if ov.DisableWatchPartitionChanges {
		out.disableWatchPartitionChanges = true
	}
	out.configure = chainFunc(base.configure, ov.Configure)
	return out, nil
}

func (c resolvedConsumer) resolveGroup(subGroup string) string {
	if c.explicitGroup != "" {
		return c.explicitGroup
	}
	if subGroup != "" {
		return subGroup
	}
	return c.defaultGroup
}

func (c resolvedConsumer) readerConfig(physicalTopic, group string, logger *slog.Logger) kafka.ReaderConfig {
	if logger == nil {
		logger = c.conn.logger
	}
	startOffset := int64(kafka.LastOffset)
	if c.startOffset == StartAtEarliest {
		startOffset = kafka.FirstOffset
	}
	cfg := kafka.ReaderConfig{
		Brokers: c.conn.brokers,
		GroupID: group,
		Topic:   physicalTopic,
		// kafka-go 的零值是 FirstOffset（earliest）；这里与 Java 客户端的默认行为对齐：
		// 新消费组从最新位置开始，已有提交位移的组不受影响。
		StartOffset: startOffset,
		// 保持同步提交（零值）：位移由 internal/loop 统一串行提交（含 CommitInterval）并处理失败。
		CommitInterval:        0,
		MinBytes:              c.minBytes,
		MaxBytes:              c.maxBytes,
		MaxWait:               c.maxWait,
		WatchPartitionChanges: !c.disableWatchPartitionChanges,
		Dialer:                c.conn.dialer(),
		Logger:                kafkaLogger{logger, slog.LevelDebug},
		ErrorLogger:           kafkaLogger{logger, slog.LevelWarn},
	}
	if c.configure != nil {
		c.configure(&cfg)
	}
	return cfg
}

func chainFunc[T any](a, b func(T)) func(T) {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	default:
		return func(v T) {
			a(v)
			b(v)
		}
	}
}

func validateAcks(a Acks) error {
	switch a {
	case RequireAll, RequireOne, RequireNone:
		return nil
	default:
		return fmt.Errorf("messaging/kafkago: unknown acks %d", a)
	}
}

func validateCompression(c Compression) error {
	switch c {
	case NoCompression, Gzip, Snappy, Lz4, Zstd:
		return nil
	default:
		return fmt.Errorf("messaging/kafkago: unknown compression %d", c)
	}
}

func validateStartOffset(s StartOffset) error {
	switch s {
	case StartAtLatest, StartAtEarliest:
		return nil
	default:
		return fmt.Errorf("messaging/kafkago: unknown start offset %d", s)
	}
}

func acksToKafka(a Acks) kafka.RequiredAcks {
	switch a {
	case RequireOne:
		return kafka.RequireOne
	case RequireNone:
		return kafka.RequireNone
	default:
		return kafka.RequireAll
	}
}

func compressionToKafka(c Compression) kafka.Compression {
	switch c {
	case Gzip:
		return kafka.Gzip
	case Snappy:
		return kafka.Snappy
	case Lz4:
		return kafka.Lz4
	case Zstd:
		return kafka.Zstd
	default:
		return kafka.Compression(0)
	}
}

// kafkaLogger 把 kafka-go 的日志桥接到 slog。
type kafkaLogger struct {
	logger *slog.Logger
	level  slog.Level
}

// Printf 实现 kafka-go 的 Logger 接口。
func (l kafkaLogger) Printf(format string, args ...any) {
	if !l.logger.Enabled(context.Background(), l.level) {
		return
	}
	l.logger.Log(context.Background(), l.level, fmt.Sprintf(format, args...))
}
