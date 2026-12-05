// Package inttest 提供各引擎驱动共用的行为契约与集成测试场景套件。
//
// 它只依赖核心包，本身没有测试入口：各驱动模块（contrib/kafkago、contrib/franz、contrib/redis）
// 在自己的集成测试里提供驱动的实现，然后调用 Run 运行同一套场景，以此验证不同驱动的行为一致：
//
//   - 契约场景（每个驱动必须满足）：关闭后不泄漏 goroutine；对"连接失败即不可恢复"的引擎，
//     启动时引擎不可达要报错而不是静默挂住。它们只需要 Driver.NewSender / NewReceiver；
//   - 消息语义场景（顺序、提交、失败重投、死信队列、优雅停止等）：需要真实引擎，
//     通过 Driver.NewAdmin 提供的管理客户端创建资源，只在 NewAdmin 非空时运行。
//
// 消息语义场景需要通过环境变量指定引擎地址才会运行，会创建带唯一前缀的资源并在结束时尽力清理。
package inttest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxland/messaging-go"
)

// Admin 是场景套件管理 Kafka 资源所需的操作，由驱动模块用自己的管理客户端实现。
// 所有方法都是同步调用，ctx 超时应返回错误。
type Admin interface {
	// CreateTopic 创建指定名称、分区数的 topic（已存在视为成功），并等到元数据就绪。
	CreateTopic(ctx context.Context, name string, partitions int) error
	// DeleteTopics 删除 topic。
	DeleteTopics(ctx context.Context, names []string) error
	// DeleteGroups 删除消费组。
	DeleteGroups(ctx context.Context, names []string) error
}

// ReceiverOptions 定制测试中创建的 Receiver 参数。
type ReceiverOptions struct {
	DrainTimeout   time.Duration
	CommitInterval time.Duration
	FromEarliest   bool
	// LogicalTopic / PhysicalTopic 非空时配置逻辑 topic 到物理 topic 的映射（可同时带 ExplicitGroup）。
	LogicalTopic  string
	PhysicalTopic string
	ExplicitGroup string
}

// SenderOptions 定制测试中创建的 Sender 参数。
type SenderOptions struct {
	LogicalTopic  string
	PhysicalTopic string
	// Partitioner 让生产端替换默认的分区算法，零值表示沿用驱动默认值。
	Partitioner CustomPartitioner
}

// CustomPartitioner 描述场景里让生产端换用的分区算法。
type CustomPartitioner int

const (
	// BuiltinPartitioner 使用驱动内置的 FNV1a（与 sarama 的默认算法一致）。
	BuiltinPartitioner CustomPartitioner = iota + 1
	// FuncPartitioner 使用一个与 FNV1a 等价的函数分区器。
	FuncPartitioner
)

// Driver 描述一个参与测试的引擎驱动。
type Driver struct {
	// Name 是驱动名，用作子测试名。
	Name string
	// Env 是引擎地址的环境变量名（逗号分隔）。未设置时跳过消息语义场景。
	Env string
	// NewAdmin 为地址列表创建管理客户端。为 nil 时只运行契约场景。
	NewAdmin func(addresses []string) Admin
	// NewSender 创建生产端。
	NewSender func(addresses []string, logger *slog.Logger, opts SenderOptions) (messaging.Sender, error)
	// NewReceiver 创建消费端。
	NewReceiver func(addresses []string, logger *slog.Logger, opts ReceiverOptions) (messaging.Receiver, error)
	// Unreachable 返回一个不可达引擎的地址，供 UnreachableAtStartFails 使用。为 nil 时跳过该场景。
	//
	// 只适用于"连接失败即不可恢复"的引擎：Redis 的 Pub/Sub 订阅在连接失败时只会被后台重连循环
	// 静默吞掉，必须把错误显式报出来。Kafka 的 broker 短暂不可达是正常运维事件，驱动应无限重试
	// 而不是退出，所以 Kafka 驱动不设置它。
	Unreachable []string
	// SubscribeOptions 返回契约场景订阅时附加的参数。需要消费组的引擎（Kafka）用传入的 group：
	// 契约场景每一轮都给一个新的 group，避免同一消费组连续加入 / 离开触发 rebalance 等待。
	// 引擎自己决定订阅语义的（Redis Pub/Sub）留空。
	SubscribeOptions func(destination, group string) []messaging.SubscribeOption
	// Topic / Partition / Offset 读取驱动填充在消息元数据中的物理 topic、分区号与位移。
	Topic     func(msg *messaging.Message) (string, bool)
	Partition func(msg *messaging.Message) (int32, bool)
	Offset    func(msg *messaging.Message) (int64, bool)
	// Lag 查询消费组 group 在 destination 各分区上的滞后量（高水位减已提交位移），返回分区号到滞后量的
	// 映射，topic 的每个分区一项；分区在该消费组下从未提交过位移时值为负数。为 nil 时跳过 Lag 场景。
	Lag func(ctx context.Context, receiver messaging.Receiver, destination, group string) (map[int32]int64, error)
	// PartitionOf 返回 key 在 n 个分区里按驱动的 FNV1a 算法应落的分区下标，供 CustomPartitioner 场景核对。
	// 为 nil 时跳过该场景。
	PartitionOf func(key string, n int) int
}

// Run 在驱动 d 上运行契约场景；Driver 提供了管理客户端且设置了引擎地址时再运行消息语义场景。
func Run(t *testing.T, d Driver) {
	t.Helper()
	t.Run(d.Name, func(t *testing.T) {
		runContract(t, d)
		runSemantic(t, d)
	})
}

// runSemantic 在驱动提供了管理客户端且设置了引擎地址时运行消息语义场景。
// 没有管理客户端的驱动（Redis）只运行契约场景，直接返回而不是 Skip：
// Skip 会把父测试标成 SKIP，盖掉已经通过的契约场景。
func runSemantic(t *testing.T, d Driver) {
	t.Helper()
	if d.NewAdmin == nil {
		return
	}
	addresses, ok := brokersFromEnv(d.Env)
	if !ok {
		t.Skipf("set %s to run integration tests", d.Env)
	}
	e := &env{brokers: addresses, admin: d.NewAdmin(addresses)}
	for _, s := range semanticScenarios {
		t.Run(s.name, func(t *testing.T) { s.run(t, e, d) })
	}
}

// semanticScenarios 是需要真实引擎的消息语义场景。
var semanticScenarios = []struct {
	name string
	run  func(*testing.T, *env, Driver)
}{
	{"ProduceAndConsume", testProduceAndConsume},
	{"CommitsPersistAcrossRestarts", testCommitsPersist},
	{"PeriodicCommitPersistsOnStop", testPeriodicCommitPersists},
	{"LogicalToPhysicalTopicMapping", testLogicalToPhysicalMapping},
	{"FailedMessageStopsAndIsRedelivered", testFailedMessageIsRedelivered},
	{"ErrorHandlerSendsToDLQ", testDeadLetterQueue},
	{"ManualAck", testManualAck},
	{"CompetingConsumersShareTheWork", testCompetingConsumers},
	{"GroupsEachReceiveEverything", testGroupsBroadcast},
	{"InterruptedHandlerIsNotCommitted", testInterruptedHandler},
	{"SingleSendReturnsPromptly", testSingleSendReturnsPromptly},
	{"Lag", testLag},
	{"LagWithLogicalToPhysicalTopicMapping", testLagWithMapping},
	{"CustomPartitioner", testCustomPartitioner},
}

// env 保存一轮测试共用的 broker 地址与管理客户端。
type env struct {
	brokers []string
	admin   Admin
}

// brokersFromEnv 从环境变量读取逗号分隔的地址列表，未设置时返回 false。
func brokersFromEnv(name string) ([]string, bool) {
	raw := os.Getenv(name)
	if raw == "" {
		return nil, false
	}
	return strings.Split(raw, ","), true
}

// cluster 记录一个场景创建的 topic 与消费组，并在场景结束时清理。
type cluster struct {
	brokers []string
	admin   Admin
	logger  *slog.Logger
	mu      sync.Mutex
	topics  []string
	groups  []string
}

func newCluster(t *testing.T, e *env) *cluster {
	t.Helper()
	c := &cluster{
		brokers: e.brokers,
		admin:   e.admin,
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if os.Getenv("MESSAGING_KAFKA_VERBOSE") != "" {
		c.logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	t.Cleanup(c.cleanup)
	return c
}

func (c *cluster) sender(t *testing.T, d Driver, opts ...SenderOptions) *messaging.Producer {
	t.Helper()
	var opt SenderOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	sender, err := d.NewSender(c.brokers, c.logger, opt)
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	producer, err := messaging.NewProducer(sender, messaging.WithLogger(c.logger))
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	return producer
}

func (c *cluster) consumer(t *testing.T, d Driver, ropts ReceiverOptions, opts ...messaging.Option) *messaging.Consumer {
	t.Helper()
	receiver, err := d.NewReceiver(c.brokers, c.logger, ropts)
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}
	opts = append(opts, messaging.WithLogger(c.logger))
	consumer, err := messaging.NewConsumer(receiver, opts...)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	t.Cleanup(func() { _ = stop(consumer) })
	return consumer
}

func stop(consumer *messaging.Consumer) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return consumer.Stop(ctx)
}

// uniqueName 生成合法且唯一的名称（小写字母、数字、连字符）。
func uniqueName(prefix string) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("mgo-it-%s-%d-%s", prefix, time.Now().UnixNano()%1e9, hex.EncodeToString(b[:]))
}

func (c *cluster) newGroup() string {
	name := uniqueName("grp")
	c.mu.Lock()
	c.groups = append(c.groups, name)
	c.mu.Unlock()
	return name
}

// newTopic 创建一个带唯一名称的 topic。
func (c *cluster) newTopic(t *testing.T, partitions int) string {
	t.Helper()
	return c.createTopic(t, uniqueName("topic"), partitions)
}

// createTopic 创建指定名称、分区数的 topic，并等待元数据就绪。
func (c *cluster) createTopic(t *testing.T, name string, partitions int) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.admin.CreateTopic(ctx, name, partitions); err != nil {
		t.Fatalf("create topic %s: %v", name, err)
	}
	c.mu.Lock()
	c.topics = append(c.topics, name)
	c.mu.Unlock()
	return name
}

// cleanup 尽力删除本场景创建的 topic 与消费组。
func (c *cluster) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c.mu.Lock()
	topics, groups := slices.Clone(c.topics), slices.Clone(c.groups)
	c.mu.Unlock()
	if len(groups) > 0 {
		_ = c.admin.DeleteGroups(ctx, groups)
	}
	if len(topics) > 0 {
		_ = c.admin.DeleteTopics(ctx, topics)
	}
}
