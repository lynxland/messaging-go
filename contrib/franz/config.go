// Package franz 基于 github.com/twmb/franz-go 实现 Kafka 引擎，提供 messaging.Sender 与 messaging.Receiver。
//
// 与之并列的 kafkago 包基于 segmentio/kafka-go 提供同样的能力，两者的配置结构、枚举与
// 消息元数据保持对称，业务代码只需替换构造即可在两个驱动之间切换。
//
// 配置模型：
//   - 业务代码只使用逻辑目的地名，不接触底层引擎参数；
//   - SenderConfig / ReceiverConfig 均由 Conn（全局集群兜底）+ Default（全局参数兜底）+
//     Topics（按逻辑 topic 覆写物理 Topic / Group / Conn / 批处理或提交参数）三部分构成；
//   - Conn 与 Default 均可留空：留空时仅允许访问 Topics 中显式登记的逻辑 topic，且每个条目需提供 Conn；
//   - 连接与发送配置相同的不同条目自动共享同一个底层 kgo.Client，避免连接放大。
//
// 默认行为：
//   - 生产端按 Key 做 Murmur2 哈希分区（与 Java 客户端一致；可用 ProducerConfig.Partitioner 更换），
//     acks=all，不攒批；
//   - 消费端必须指定消费组（Topics[logical].Group > Subscribe WithGroup > Default.Group），
//     新消费组从最新位置开始；分区分配策略为 Range + RoundRobin（eager，与 kafka-go / Java 默认兼容）；
//   - 关闭 franz-go 自带的 autocommit，位移只在消息处理成功后由 internal/loop 显式提交（支持 CommitInterval）；
//   - 并发消费时按 Key 分配 worker，相同 Key 保持顺序（见 messaging.Subscription.Concurrency）；
//   - Receiver.Lag 查询消费组在各分区上的滞后量，供监控采集使用。
package franz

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

	kgo "github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	kafkacommon "github.com/lynxland/messaging-go/contrib/kafkacommon"
)

// 与 kafkago 包共享的类型：在两个驱动之间切换时无需修改业务代码。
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
	// NoLinger 在 topic 级覆盖配置中用于显式覆写回"不攒批"（BatchTimeout = 0）。
	NoLinger time.Duration = -1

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
	ErrNoBrokers = errors.New("messaging/franz: at least one broker is required")
	// ErrGroupRequired 表示 Kafka 订阅没有指定消费组。
	ErrGroupRequired = errors.New("messaging/franz: consumer group is required")
	// ErrUnknownTopic 表示没有全局默认集群兜底，且逻辑 topic 未在 Topics 中登记。
	ErrUnknownTopic = errors.New("messaging/franz: unknown topic")
)

const (
	defaultDialTimeout  = 10 * time.Second
	defaultDrainTimeout = 30 * time.Second
	defaultBatchBytes   = int32(1 << 20)  // 1MB
	defaultMinBytes     = int32(1)        // 1B
	defaultMaxBytes     = int32(10 << 20) // 10MB
	// defaultMaxWait 与 Java 客户端的 fetch.max.wait.ms 默认值一致（franz-go 自身的默认值是 5s）。
	defaultMaxWait = 500 * time.Millisecond
)

// ConnConfig 描述一个 Kafka 集群的连接与认证参数，可在 SenderConfig 与 ReceiverConfig 间复用。
type ConnConfig struct {
	// Brokers 是 Kafka 集群种子地址列表。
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
	// 驱动内部的 Info / Debug 日志映射为 Debug 级别，Warn / Error 保持原级别。
	Logger *slog.Logger
}

// PlainAuth 构造 PLAIN 认证机制（用户名密码明文传输，请配合 TLS 使用）。
func PlainAuth(username, password string) sasl.Mechanism {
	return plain.Plain(func(context.Context) (plain.Auth, error) {
		return plain.Auth{User: username, Pass: password}, nil
	})
}

// SCRAMAuth 构造 SCRAM 认证机制，algorithm 取 SCRAMSHA256 或 SCRAMSHA512。
func SCRAMAuth(username, password string, algorithm SCRAMAlgorithm) (sasl.Mechanism, error) {
	auth := func(context.Context) (scram.Auth, error) {
		return scram.Auth{User: username, Pass: password}, nil
	}
	switch algorithm {
	case SCRAMSHA256:
		return scram.Sha256(auth), nil
	case SCRAMSHA512:
		return scram.Sha512(auth), nil
	default:
		return nil, fmt.Errorf("messaging/franz: SCRAM auth: unknown algorithm %d", algorithm)
	}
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
	// BatchBytes 单批最大字节数（kgo.ProducerBatchMaxBytes），默认 1MB。
	BatchBytes int32
	// BatchTimeout 发送前攒批的最长等待时间（kgo.ProducerLinger），默认 0（不攒批）。
	// 在 Topics 中覆写全局正值回不攒批时，请使用 NoLinger。
	BatchTimeout time.Duration
	// IdempotentWrite 是否启用幂等生产（默认 false；开启时 Acks 必须为 RequireAll）。
	IdempotentWrite bool
	// Partitioner 决定有 Key 的消息落在哪个分区，nil 表示未设置（继承全局或默认 Murmur2，与 Java 客户端一致）。
	// 内置算法见 Murmur2 / FNV1a；自定义算法用 FuncPartitioner 包装一个函数，或实现 Partitioner 接口。
	//
	// 无 Key 的消息不交给内置算法，仍由 franz-go 粘性随机选择分区；自定义实现会对每条消息调用（无 Key 时 key 为 nil），
	// 返回值越界时按取模归一。自定义实现必须并发安全，并且只由 Key 决定结果：换批次时同一条消息可能被再问一次，
	// 答案必须相同。使用函数形式的分区器时，该 topic 不与其他 topic 共享底层 Client。
	Partitioner Partitioner
	// ClientOptions 提供底层 franz-go 选项的直接入口，在内置选项之后应用。
	// 若全局与 topic 均设置了 ClientOptions，按"先全局、后 topic"的顺序追加。
	ClientOptions []kgo.Opt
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
	// MaxWait 是 broker 在没有足够数据时最长等待多久再响应拉取请求（kgo.FetchMaxWait），默认 500ms。
	MaxWait time.Duration
	// MinBytes 是单次拉取期望的最小字节数（kgo.FetchMinBytes），默认 1。
	MinBytes int32
	// MaxBytes 是单次拉取允许的最大字节数（kgo.FetchMaxBytes），默认 10MB。
	MaxBytes int32
	// DrainTimeout 是停止时等待在途 handler 的最长时间，默认 30s。
	DrainTimeout time.Duration
	// ClientOptions 提供底层 franz-go 选项的直接入口，在内置选项之后应用；自动提交始终被关闭。
	// 若全局与 topic 均设置了 ClientOptions，按"先全局、后 topic"的顺序追加。
	ClientOptions []kgo.Opt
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

type resolvedConn struct {
	brokers     []string
	clientID    string
	tls         *tls.Config
	sasl        sasl.Mechanism
	dialTimeout time.Duration
	logger      *slog.Logger
	rawLogger   *slog.Logger
}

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
			return resolvedConn{}, fmt.Errorf("messaging/franz: broker address must not be empty")
		}
	}
	if c.DialTimeout < 0 {
		return resolvedConn{}, fmt.Errorf("messaging/franz: dial timeout must not be negative, got %s", c.DialTimeout)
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
	logger = logger.With(slog.String("kafka_driver", "franz"))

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

func (c resolvedConn) commonOpts(logger *slog.Logger) []kgo.Opt {
	if logger == nil {
		logger = c.logger
	}
	// DialTimeout 必须配合 DialTLSConfig 使用：franz-go 不允许同时设置自定义 Dialer 与 DialTLSConfig。
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.brokers...),
		kgo.ClientID(c.clientID),
		kgo.DialTimeout(c.dialTimeout),
		kgo.DialTLSConfig(c.tls),
		kgo.WithLogger(kgoLogger{logger}),
	}
	if c.sasl != nil {
		opts = append(opts, kgo.SASL(c.sasl))
	}
	return opts
}

func hasConn(c ConnConfig) bool {
	return len(c.Brokers) > 0
}

type resolvedProducer struct {
	acks         Acks
	compression  Compression
	batchBytes   int32
	batchTimeout time.Duration
	idempotent   bool
	partitioner  Partitioner
	clientOpts   []kgo.Opt
}

type clientKey struct {
	conn         connKey
	acks         Acks
	compression  Compression
	batchBytes   int32
	batchTimeout time.Duration
	idempotent   bool
	partitioner  Partitioner
}

func resolveProducerDefault(p ProducerConfig) (resolvedProducer, error) {
	if p.Topic != "" {
		return resolvedProducer{}, fmt.Errorf("messaging/franz: Default.Topic must be empty (set physical topic in Topics)")
	}
	if p.Conn != nil {
		return resolvedProducer{}, fmt.Errorf("messaging/franz: Default.Conn must be nil (set default cluster in SenderConfig.Conn)")
	}
	base := resolvedProducer{
		acks:        RequireAll,
		compression: NoCompression,
		batchBytes:  defaultBatchBytes,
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
	if ov.BatchBytes < 0 {
		return resolvedProducer{}, fmt.Errorf("messaging/franz: batch bytes must be positive, got %d", ov.BatchBytes)
	}
	if ov.BatchBytes > 0 {
		out.batchBytes = ov.BatchBytes
	}
	switch {
	case ov.BatchTimeout == NoLinger:
		out.batchTimeout = 0
	case ov.BatchTimeout < 0:
		return resolvedProducer{}, fmt.Errorf("messaging/franz: batch timeout must be non-negative or NoLinger, got %s", ov.BatchTimeout)
	case ov.BatchTimeout > 0:
		out.batchTimeout = ov.BatchTimeout
	}
	if ov.IdempotentWrite {
		out.idempotent = true
	}
	if out.idempotent && out.acks != RequireAll {
		return resolvedProducer{}, errors.New("messaging/franz: idempotent write requires Acks=RequireAll")
	}
	if ov.Partitioner != nil {
		out.partitioner = ov.Partitioner
	}
	if len(base.clientOpts) > 0 || len(ov.ClientOptions) > 0 {
		merged := make([]kgo.Opt, 0, len(base.clientOpts)+len(ov.ClientOptions))
		merged = append(merged, base.clientOpts...)
		merged = append(merged, ov.ClientOptions...)
		out.clientOpts = merged
	}
	return out, nil
}

func (p resolvedProducer) producerOpts(conn resolvedConn) []kgo.Opt {
	opts := append(conn.commonOpts(conn.logger),
		kgo.RecordPartitioner(p.kafkaPartitioner()),
		kgo.RequiredAcks(acksToKgo(p.acks)),
		kgo.ProducerBatchCompression(compressionToKgo(p.compression)),
		kgo.ProducerBatchMaxBytes(p.batchBytes),
	)
	if p.batchTimeout > 0 {
		opts = append(opts, kgo.ProducerLinger(p.batchTimeout))
	}
	// franz-go 默认开启幂等生产：它要求 acks=all，在 Kafka 3.0 之前还需要 IDEMPOTENT_WRITE 权限。
	// 为了与 kafkago 保持一致的语义与兼容性，这里默认关闭，可用 IdempotentWrite=true 显式开启。
	if !p.idempotent {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}
	return append(opts, p.clientOpts...)
}

// kafkaPartitioner 把分区器配置映射为 franz-go 的 Partitioner。
//
// 未设置时直接用 franz-go 自带的 StickyKeyPartitioner，保持驱动原有行为。显式设置的分区器统一经
// kafkacommon.Partitioner 计算，两个 Kafka 驱动因此得到完全相同的结果。
func (p resolvedProducer) kafkaPartitioner() kgo.Partitioner {
	if p.partitioner == nil {
		return kgo.StickyKeyPartitioner(nil)
	}
	return &partitionerAdapter{partitioner: p.partitioner, keyless: kgo.StickyPartitioner()}
}

// partitionerAdapter 把 kafkacommon.Partitioner 适配为 kgo.Partitioner。
type partitionerAdapter struct {
	partitioner Partitioner
	keyless     kgo.Partitioner
}

// ForTopic 实现 kgo.Partitioner：每个 topic 一个独立的分区器，无 Key 消息的粘性状态因此按 topic 隔离。
func (a *partitionerAdapter) ForTopic(topic string) kgo.TopicPartitioner {
	return &topicPartitioner{partitioner: a.partitioner, keyless: a.keyless.ForTopic(topic)}
}

type topicPartitioner struct {
	partitioner Partitioner
	keyless     kgo.TopicPartitioner
}

// RequiresConsistency 实现 kgo.TopicPartitioner：决定在"全部分区"还是"当前可写的分区"里选。
// 有 Key 的消息必须在全部分区里选，目标分区暂时不可写时等待而不是换一个，否则同一个 Key 可能落到不同分区。
// 自定义实现对无 Key 的消息也要做决定，同样必须在全部分区里选。
func (t *topicPartitioner) RequiresConsistency(r *kgo.Record) bool {
	return r.Key != nil || !kafkacommon.IsBuiltin(t.partitioner)
}

// Partition 实现 kgo.TopicPartitioner。franz-go 保证同一个 topic 的分区器不会被并发调用。
//
// 有 Key 的消息交给分区器。无 Key 的消息不交给内置算法（保持 franz-go 粘性随机选择分区的行为），
// 自定义实现则会收到 key 为 nil 的调用，由它决定落点。
func (t *topicPartitioner) Partition(r *kgo.Record, n int) int {
	if r.Key == nil && kafkacommon.IsBuiltin(t.partitioner) {
		return t.keyless.Partition(r, n)
	}
	return kafkacommon.NormalizePartition(t.partitioner.Partition(r.Key, n), n)
}

// comparablePartitioner 判断分区器能否参与 Client 的共享键：nil 与可比较类型的值可以；
// 函数等不可比较的实现不行，带这类分区器的 topic 一律独占 Client（与设置 ClientOptions 时一致）。
func comparablePartitioner(p Partitioner) bool {
	if p == nil {
		return true
	}
	t := reflect.TypeOf(p)
	return t != nil && t.Comparable()
}

type resolvedConsumer struct {
	conn           resolvedConn
	physicalTopic  string
	explicitGroup  string
	defaultGroup   string
	startOffset    StartOffset
	commitInterval time.Duration
	maxWait        time.Duration
	minBytes       int32
	maxBytes       int32
	drainTimeout   time.Duration
	clientOpts     []kgo.Opt
}

func resolveConsumerDefault(c ConsumerConfig) (resolvedConsumer, error) {
	if c.Topic != "" {
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: Default.Topic must be empty (set physical topic in Topics)")
	}
	if c.Conn != nil {
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: Default.Conn must be nil (set default cluster in ReceiverConfig.Conn)")
	}
	base := resolvedConsumer{
		defaultGroup: c.Group,
		startOffset:  StartAtLatest,
		maxWait:      defaultMaxWait,
		minBytes:     defaultMinBytes,
		maxBytes:     defaultMaxBytes,
		drainTimeout: defaultDrainTimeout,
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
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: commit interval must be non-negative or CommitImmediate, got %s", ov.CommitInterval)
	case ov.CommitInterval > 0:
		out.commitInterval = ov.CommitInterval
	}
	if ov.MaxWait < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: max wait must be positive, got %s", ov.MaxWait)
	}
	if ov.MaxWait > 0 {
		out.maxWait = ov.MaxWait
	}
	if ov.MinBytes < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: min bytes must be positive, got %d", ov.MinBytes)
	}
	if ov.MinBytes > 0 {
		out.minBytes = ov.MinBytes
	}
	if ov.MaxBytes < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: max bytes must be positive, got %d", ov.MaxBytes)
	}
	if ov.MaxBytes > 0 {
		out.maxBytes = ov.MaxBytes
	}
	if out.minBytes > out.maxBytes {
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: min bytes (%d) must not exceed max bytes (%d)", out.minBytes, out.maxBytes)
	}
	if ov.DrainTimeout < 0 {
		return resolvedConsumer{}, fmt.Errorf("messaging/franz: drain timeout must be positive, got %s", ov.DrainTimeout)
	}
	if ov.DrainTimeout > 0 {
		out.drainTimeout = ov.DrainTimeout
	}
	if len(base.clientOpts) > 0 || len(ov.ClientOptions) > 0 {
		merged := make([]kgo.Opt, 0, len(base.clientOpts)+len(ov.ClientOptions))
		merged = append(merged, base.clientOpts...)
		merged = append(merged, ov.ClientOptions...)
		out.clientOpts = merged
	}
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

func (c resolvedConsumer) consumerOpts(physicalTopic, group string, logger *slog.Logger) []kgo.Opt {
	reset := kgo.NewOffset().AtEnd()
	if c.startOffset == StartAtEarliest {
		reset = kgo.NewOffset().AtStart()
	}
	opts := append(c.conn.commonOpts(logger),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(physicalTopic),
		// 与 Java 客户端的默认行为对齐：新消费组从最新位置开始，已有提交位移的组不受影响。
		kgo.ConsumeResetOffset(reset),
		kgo.FetchMaxWait(c.maxWait),
		kgo.FetchMinBytes(c.minBytes),
		kgo.FetchMaxBytes(c.maxBytes),
		// 与 kafka-go / Java 客户端的默认策略一致（eager）。franz-go 默认的 cooperative-sticky
		// 与 eager 协议不兼容，同一消费组里混用不同驱动的成员时必须以 eager 协商。
		kgo.Balancers(kgo.RangeBalancer(), kgo.RoundRobinBalancer()),
	)
	opts = append(opts, c.clientOpts...)
	// 必须放在 ClientOptions 之后，确保无法被重新开启（见包注释）。
	opts = append(opts, kgo.DisableAutoCommit())
	return opts
}

func validateAcks(a Acks) error {
	switch a {
	case RequireAll, RequireOne, RequireNone:
		return nil
	default:
		return fmt.Errorf("messaging/franz: unknown acks %d", a)
	}
}

func validateCompression(c Compression) error {
	switch c {
	case NoCompression, Gzip, Snappy, Lz4, Zstd:
		return nil
	default:
		return fmt.Errorf("messaging/franz: unknown compression %d", c)
	}
}

func validateStartOffset(s StartOffset) error {
	switch s {
	case StartAtLatest, StartAtEarliest:
		return nil
	default:
		return fmt.Errorf("messaging/franz: unknown start offset %d", s)
	}
}

func acksToKgo(a Acks) kgo.Acks {
	switch a {
	case RequireOne:
		return kgo.LeaderAck()
	case RequireNone:
		return kgo.NoAck()
	default:
		return kgo.AllISRAcks()
	}
}

func compressionToKgo(c Compression) kgo.CompressionCodec {
	switch c {
	case Gzip:
		return kgo.GzipCompression()
	case Snappy:
		return kgo.SnappyCompression()
	case Lz4:
		return kgo.Lz4Compression()
	case Zstd:
		return kgo.ZstdCompression()
	default:
		return kgo.NoCompression()
	}
}

// kgoLogger 把 franz-go 的日志桥接到 slog。
type kgoLogger struct {
	logger *slog.Logger
}

// Level 实现 kgo.Logger：始终上报 Debug，由 slog 按实际级别过滤。
func (l kgoLogger) Level() kgo.LogLevel { return kgo.LogLevelDebug }

// Log 实现 kgo.Logger。
func (l kgoLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	target := slog.LevelDebug // franz-go 的 Info 相当啰嗦，统一降为 Debug
	switch level {
	case kgo.LogLevelError:
		target = slog.LevelError
	case kgo.LogLevelWarn:
		target = slog.LevelWarn
	case kgo.LogLevelNone:
		return
	}
	if !l.logger.Enabled(context.Background(), target) {
		return
	}
	l.logger.Log(context.Background(), target, msg, keyvals...)
}
