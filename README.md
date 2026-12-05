# messaging-go

Go 消息库：提供与引擎无关的**生产端**与**消费端**抽象，支持 Kafka（`kafkago` / `franz` 两个驱动）
与 Redis（Streams / Pub/Sub / Shard Pub/Sub），链路追踪、Protobuf 等能力以扩展模块提供。

- **核心包零第三方依赖**。每个引擎、每个扩展都是独立的 Go 模块，业务只引入用到的那个。
- **引擎只需要实现两个接口**（`Sender` / `Receiver`）。确认协议、中间件、重试、死信队列这些
  横切逻辑在核心包里实现一次，各引擎的行为因此一致。
- **没有层层抽象**：两个门面（`Producer` / `Consumer`）、函数式选项、`net/http` 风格的中间件函数。
- **至少一次与按 Key 保序**：支持确认的引擎在消息处理成功后才确认；并发消费时相同 Key 始终串行。
- **泛型订阅**：`SubscribeTyped[T]` 自动把消息体解码为业务对象。
- **接入 Kratos**：`Consumer.Start` / `Stop` 的签名与 `kratos transport.Server` 一致。

需要 Go 1.25 或更高版本。

## 包结构

这是一个多模块仓库：根模块只含核心，每个引擎是一个可以独立引用、独立发布的 Go 模块。

```
messaging-go/                        根模块 github.com/lynxland/messaging-go，零第三方依赖
├── message.go marshaler.go …        核心包 messaging
├── memory/                          进程内引擎，用于单元测试
├── internal/loop/                   两个 Kafka 驱动共用的消费循环（分槽并发、位移追踪、提交）
├── internal/inttest/                各引擎共用的驱动契约与集成测试场景套件
├── go.work                          本地开发用的工作区，把下面各个模块和根模块放在一起
├── contrib/kafkacommon/             独立模块：两个 Kafka 驱动共用的配置枚举、消息元数据、分区器与消费滞后量
├── contrib/kafkago/                 独立模块：Kafka 驱动 github.com/segmentio/kafka-go
├── contrib/franz/                   独立模块：Kafka 驱动 github.com/twmb/franz-go
├── contrib/redis/                   独立模块：Redis 引擎 github.com/redis/go-redis/v9（Streams / Pub/Sub / Shard Pub/Sub）
├── contrib/protobuf/                独立模块：Protobuf Marshaler 扩展包
├── contrib/otel/                    独立模块：OpenTelemetry 链路追踪中间件
└── examples/                        独立模块：生产端 / 消费端示例
```

根模块 `messaging` 不依赖任何消息引擎的客户端；引擎各自是独立的模块，业务只引入用到的那个，
不会被迫拉进别的驱动。新增一种引擎就是新增一个 `contrib/` 模块（例如 `contrib/redis`），
在里面实现两个接口：

```go
type Sender interface {
	Send(ctx context.Context, destination string, msgs ...*Message) error
	Close() error
}

type Receiver interface {
	Receive(ctx context.Context, sub Subscription, handler HandlerFunc) error
	Close() error
}
```

`internal/` 下的包是给 `contrib/` 里的引擎用的内部实现：它们的模块路径以根模块路径为前缀，
按 Go 的 internal 规则可以跨模块导入，而业务代码的路径前缀不同，导入不到——所以它们
不会成为公开 API，也不需要在各个驱动之间复制。

`contrib/kafkacommon` 与之类似，是 `kafkago` / `franz` 共用的类型与算法；区别在于它是公开的独立模块，
两个驱动包通过类型别名重新导出它的定义，业务代码在驱动包里就能拿到全部能力，通常不需要直接引入它。

### 安装

核心包和驱动分开引入，各是一个模块：

```bash
go get github.com/lynxland/messaging-go
go get github.com/lynxland/messaging-go/contrib/kafkago   # 或 /contrib/franz
go get github.com/lynxland/messaging-go/contrib/redis     # Redis：Streams / Pub/Sub / Shard Pub/Sub
go get github.com/lynxland/messaging-go/contrib/protobuf  # 可选：Protobuf Marshaler
go get github.com/lynxland/messaging-go/contrib/otel       # 可选：链路追踪中间件
```

```go
import (
	"github.com/lynxland/messaging-go"
	"github.com/lynxland/messaging-go/contrib/kafkago"
)
```

## 快速开始

### 生产端

```go
sender, err := kafkago.NewSender(kafkago.SenderConfig{
	Conn: kafkago.ConnConfig{Brokers: []string{"127.0.0.1:9092"}},
})
if err != nil {
	return err
}
defer sender.Close()

producer, err := messaging.NewProducer(sender)

// 把业务对象编码为 JSON（content-type: application/json）并发送。
// Key 决定分区：相同 Key 的消息落在同一分区，消费端按 Key 保序。
err = producer.MarshalAndSend(ctx, "order.events", OrderCreated{ID: "o-1"},
	messaging.WithKey("o-1"),
	messaging.WithHeader("source", "order-service"),
)

// 发送原始字节，或者批量发送。
err = producer.Send(ctx, "order.events", messaging.NewMessage([]byte("raw")))
err = producer.SendBatch(ctx, "order.events", []*messaging.Message{msg1, msg2})
```

发送时 `id` 与 `timestamp` 两个标准消息头会按需自动补全；已有的消息头不会被覆盖。
`Send` 返回 `nil` 表示消息已按 `Acks` 配置被 broker 确认。`Send` 是同步调用，耗时主要是一次
broker 往返；少量消息不会被攒批拖延（kafkago 默认 `BatchTimeout` 为 1ms）。

### 消费端

```go
receiver, err := kafkago.NewReceiver(kafkago.ReceiverConfig{
	Conn: kafkago.ConnConfig{Brokers: []string{"127.0.0.1:9092"}},
})

consumer, err := messaging.NewConsumer(receiver,
	messaging.WithConsumeMiddleware(messaging.Recover(), messaging.Retry(3, 500*time.Millisecond)),
	messaging.WithErrorHandler(messaging.DLQErrorHandler(producer, "")), // 失败消息转入 <topic>.DLT
)

// 泛型订阅：消息体自动解码为 OrderCreated。
err = messaging.SubscribeTyped[OrderCreated](consumer, "order.events",
	func(ctx context.Context, msg *messaging.TypedMessage[OrderCreated]) error {
		return billingService.Charge(ctx, msg.Payload)
	},
	messaging.WithGroup("billing-service"),
	messaging.WithConcurrency(4), // 同一 Key 保持顺序
)

go func() {
	<-shutdownSignal
	_ = consumer.Stop(shutdownCtx)
}()

err = consumer.Start(ctx) // 阻塞；只有订阅因错误停止时才返回非 nil，多条订阅都失败时包含每一条的原因
```

也可以直接处理原始消息：

```go
consumer.Subscribe("order.events", func(ctx context.Context, msg *messaging.Message) error {
	partition, _ := kafkago.Partition(msg)
	offset, _ := kafkago.Offset(msg)
	log.Printf("%s/%d@%d: %s", msg.Destination, partition, offset, msg.Payload)
	return nil
}, messaging.WithGroup("audit-service"))
```

### 接入 Kratos

`Consumer.Start(ctx) error` 与 `Consumer.Stop(ctx) error` 的签名和 `kratos transport.Server` 一致，
可以直接注册，由 Kratos 负责优雅停机：

```go
kratosApp := kratos.New(
	kratos.Server(consumer), // 收到退出信号时 Kratos 会调用 consumer.Stop
)
```

## 核心概念

### Message

```go
type Message struct {
	Key         string            // 路由键（Kafka 分区键），空表示不使用
	Payload     []byte            // 消息体
	Headers     messaging.Headers // map[string]string，随消息传输
	Destination string            // 来源（仅消费端有效）
	Metadata    map[string]any    // 引擎元数据，例如分区、位移（仅消费端有效）
}
```

前三个字段会被引擎传输；`Destination` 与 `Metadata` 由引擎在消费端填充，通过引擎包提供的
函数类型安全地读取（例如 `kafkago.Partition` / `Offset` / `Timestamp`、`redis.StreamID` / `Channel`）。

`Headers` 实现了 OpenTelemetry 的 `propagation.TextMapCarrier`（`Get` / `Set` / `Keys`），
可以直接用于链路追踪上下文的注入与提取，而核心包并不依赖 OpenTelemetry。

### Marshaler

`Producer.MarshalAndSend` 用 `Marshaler` 编码出站消息，`SubscribeTyped` 用它解码入站消息，
默认是 `JSONMarshaler`。通过 `messaging.WithMarshaler(...)` 可以换成 `RawMarshaler`（字节透传）
或自己的实现（例如 Protobuf）。

需要 Protobuf 时引入扩展模块 `contrib/protobuf`（独立模块，只额外依赖 `google.golang.org/protobuf`），
编解码选项直接使用 protobuf 自己的定义：

```go
import "github.com/lynxland/messaging-go/contrib/protobuf"

producer, err := messaging.NewProducer(sender, messaging.WithMarshaler(protobuf.Marshaler{
    MarshalOptions:   proto.MarshalOptions{Deterministic: true},
    UnmarshalOptions: proto.UnmarshalOptions{DiscardUnknown: true},
}))
consumer, err := messaging.NewConsumer(receiver, messaging.WithMarshaler(protobuf.Marshaler{}))

// 业务对象必须是生成的 proto 消息的指针（proto.Message）。
err = producer.MarshalAndSend(ctx, "order.events", &orderpb.OrderCreated{Id: "o-1"}, messaging.WithKey("o-1"))
err = messaging.SubscribeTyped[orderpb.OrderCreated](consumer, "order.events",
    func(ctx context.Context, msg *messaging.TypedMessage[orderpb.OrderCreated]) error {
        return billingService.Charge(ctx, msg.Payload)
    },
    messaging.WithGroup("billing-service"),
)
```

消息体的 content-type 是 `application/protobuf`。

### Producer

| 方法 | 说明 |
|---|---|
| `Send(ctx, dest, msgs...)` | 发送已构造好的消息 |
| `SendBatch(ctx, dest, msgs)` | 同 `Send`，一次发送多条 |
| `MarshalAndSend(ctx, dest, payload, opts...)` | 编码业务对象后发送 |
| `Close()` | 关闭底层 Sender |

`messaging.WithSendMiddleware(...)` 可以为所有出站消息补充逻辑，例如注入追踪头、审计日志。

### Consumer：确认与错误处理

一条消息的处理链自外向内是：**确认协议 → Consumer 级中间件 → 订阅级中间件 → handler**。

- **AckAuto（默认）**：handler 返回 `nil` 即确认；返回 `error` 交给 `ErrorHandler`。
  `ErrorHandler` 返回 `nil` 表示失败已被妥善处理（例如已转入死信队列），消息照常确认；
  否则订阅停止，这条消息不会被确认，之后重新投递。
- **AckManual**（`messaging.WithAckMode(messaging.AckManual)`）：handler 必须显式调用
  `msg.Ack(ctx)`。没有 Ack 就返回、或者调用了 `msg.Nack(ctx)`，都按处理失败处理。
  任何模式下 `Nack` 都表示失败——否则这条消息既不会被确认、也无法被重新投递。

默认的 `ErrorHandler` 是 **fail-fast**：记录错误日志并停止订阅。这样做的理由是保证至少一次——
一条处理不了的消息如果被静默跳过就等于丢了。需要重试请叠加 `Retry` 中间件；
需要跳过或转入死信队列，让 `ErrorHandler` 返回 `nil`，或者直接用 `DLQErrorHandler`。

| 内置中间件 | 说明 |
|---|---|
| `Recover()` | 把 handler 的 panic 转成 error |
| `Retry(attempts, delay)` | 失败后重试，适合瞬时错误；handler 不幂等时慎用 |
| `Logging()` | Debug 级别记录每条消息的处理，失败记为 Error |

### 死信队列

`DLQErrorHandler(producer, "")` 会把处理失败的消息原样（Key / Payload / Headers）发到
`<topic>.DLT`，并追加 `dlq.original-destination` 与 `dlq.error` 两个消息头，然后视为已处理。

### 跨引擎路由

需要在同一个 `Producer` / `Consumer` 中把不同目的地分发到不同引擎（例如主业务走 Kafka、
缓存失效走 Redis Pub/Sub）时，可以使用 `SenderRouter` / `ReceiverRouter`：

```go
senderRouter, err := messaging.NewSenderRouter(messaging.SenderRouterConfig{
	Default:  kafkaSender, // 兜底，可为 nil（未命中返回 ErrNoRoute）
	Routes:   map[string]messaging.Sender{"cache.invalidate": redisPubSubSender},
	Prefixes: map[string]messaging.Sender{"stream.": redisStreamSender},
})
producer, err := messaging.NewProducer(senderRouter)
```

匹配优先级：`Groups`（仅 `ReceiverRouter`）> `Routes`（精确）> `Prefixes`（最长前缀优先）> `Default`。
构造后路由表不可变、并发读无锁，`Close()` 幂等且按底层实例去重关闭。

## 投递保证与顺序

| 引擎 | 投递保证 | 确认方式 | 按 Key 保序 |
|---|---|---|---|
| Kafka（`kafkago` / `franz`） | 至少一次 | 处理成功后提交位移 | 跨进程：相同 Key 落到同一分区 |
| Redis Streams | 至少一次 | 处理成功后 XACK，超时未确认的消息被重新认领 | 同一消费者内 |
| Redis Pub/Sub、Shard Pub/Sub | 至多一次，不在线就丢 | 无确认语义 | 同一进程内 |

- **处理成功才确认**：handler 返回 `nil`（或 `ErrorHandler` 返回 `nil`）之后才确认。处理失败、
  停止时被丢弃、处理中被中断的消息都不会被确认，支持确认的引擎会在之后重新投递它们。
- **按 Key 保序**：`WithConcurrency(n)` 并发消费时，消息按 Key 哈希分配到固定的 worker，
  相同 Key 始终串行；不同 Key 之间不保证顺序，没有 Key 的消息轮询分配。
- **优雅停止**：`Stop` 等待在途 handler 处理完成（默认最长 30s，`WithDrainTimeout` 可调）。
  尚未开始处理的消息不再投递，支持确认的引擎会在下次启动后重新投递它们。

各引擎的实现细节见下面的章节。

## Kafka 引擎

`kafkago`（segmentio/kafka-go）与 `franz`（twmb/franz-go）是两个并列的驱动，
配置结构、枚举与消息元数据保持对称，业务代码只需要替换构造：

```go
conn := kafkago.ConnConfig{Brokers: brokers, TLS: tlsCfg}
receiver, err := kafkago.NewReceiver(kafkago.ReceiverConfig{Conn: conn})
```

### 配置模型：全局兜底、按 topic 覆写、多集群与逻辑/物理名分离

`SenderConfig` 与 `ReceiverConfig` 均由三部分组成：**`Conn`（全局集群兜底）+ `Default`（全局参数兜底）+ `Topics`（按逻辑 topic 覆写）**。
业务代码只写逻辑名，不接触底层引擎参数；`Conn` 与 `Default` 均可留空（留空时仅允许访问 `Topics` 中登记的逻辑 topic，且每个条目提供自己的 `Conn`）：

```go
mainConn := kafkago.ConnConfig{Brokers: []string{"kafka-main:9092"}}
biConn   := kafkago.ConnConfig{Brokers: []string{"kafka-bi:9092"}}

sender, err := kafkago.NewSender(kafkago.SenderConfig{
	Conn: mainConn,
	Default: kafkago.ProducerConfig{
		BatchSize:    100,
		BatchTimeout: 5 * time.Millisecond,
		Compression:  kafkago.Snappy,
	},
	Topics: map[string]kafkago.ProducerConfig{
		"order": {
			Topic:        "topic_order_dev",
			BatchSize:    1,
			BatchTimeout: time.Millisecond,
			Compression:  kafkago.NoCompression,
		},
		"metrics": {
			Conn:         &biConn,
			Topic:        "bi_metrics_dev",
			BatchSize:    1000,
			BatchTimeout: 100 * time.Millisecond,
			Acks:         kafkago.RequireOne,
		},
	},
})

receiver, err := kafkago.NewReceiver(kafkago.ReceiverConfig{
	Conn: mainConn,
	Default: kafkago.ConsumerConfig{
		CommitInterval: time.Second,
		MaxWait:        500 * time.Millisecond,
	},
	Topics: map[string]kafkago.ConsumerConfig{
		"order": {
			Topic:          "topic_order_dev",
			Group:          "billing_dev",
			CommitInterval: kafkago.CommitImmediate, // 覆写回推进即提交
		},
		"order.audit": {
			Topic:          "topic_order_dev",
			Group:          "audit_dev",
			StartOffset:    kafkago.StartAtEarliest,
			CommitInterval: 5 * time.Second,
		},
	},
})
```

- **消费组优先级**：`Topics[logical].Group` > `Subscribe` 的 `WithGroup` > `Default.Group`；三者均为空返回 `ErrGroupRequired`。
- **逻辑/物理名隔离**：消费端 `msg.Destination` 始终还原为逻辑名（保证 `DLQErrorHandler` 等链路一致），真实物理 topic 可通过 `kafkago.Topic(msg)` / `franz.Topic(msg)` 读取。
- **底层资源复用**：连接参数相同的条目自动共享底层连接池（`kafkago` 共享 `*kafka.Transport`）；同集群且生效 `ProducerConfig` 相同的多个 topic 自动共享同一个 `*kafka.Writer` / `*kgo.Client`。

两者共用的默认行为：

- 生产端 Murmur2 分区（可用 `ProducerConfig.Partitioner` 更换，见「分区器」）、`Acks=RequireAll`、不压缩；消费端必须指定消费组；
- 新消费组从**最新**位置开始（`StartAtLatest`，与 Java 的 `auto.offset.reset=latest` 一致），
  已有提交位移的组不受影响；需要从头消费时在 `ConsumerConfig` 中设 `StartOffset: StartAtEarliest`；
- 拉取请求最长等待 500ms（`MaxWait`），位移默认推进即同步提交（`CommitInterval: 0`），可设为正时长按周期批量提交。

### 可靠性

- **至少一次**：位移只在消息处理成功之后提交；处理失败、处理中被停止信号打断的消息都不会提交。
- **按 Key 保序**：生产端用与 Java 客户端一致的 Murmur2 分区，相同 Key 落到同一分区；
  消费端并发时按 Key 哈希分配到固定 worker。
- **乱序完成不丢消息**：并发下 worker 可能乱序完成，提交只推进每个分区"连续已处理"的前缀。
- **优雅停止**：`Stop` 等待在途 handler 处理完成，然后同步 `Flush` 提交最后一批位移（即使配置了较长的 `CommitInterval` 也不会丢失进度）。尚未开始的记录直接丢弃，它们未提交，下次启动会重新投递。

需要按 Key 保序时请务必设置 Key。无 Key 的消息在两个驱动下的分布方式不同，都不保证落在
哪一个分区；而消费组里**没有提交位移的分区会按默认策略从最新位置开始**，所以靠无 Key
消息做多分区消费时，新加入的消费者可能收不到它加入之前写入其他分区的消息。

### 配置项

- **`ConnConfig`**：`Brokers`、`ClientID`、`TLS`、`SASL`（可用 `PlainAuth` / `SCRAMAuth` 构造）、`DialTimeout`（默认 10s）、`Logger`（默认 `slog.Default()`）。
- **`ProducerConfig`**：`Topic`、`Conn`、`Acks`（默认 `RequireAll`）、`Compression`（默认 `NoCompression`）、`BatchSize`（仅 `kafkago`，默认 100）、`BatchBytes`（默认 1MB）、`BatchTimeout`（`kafkago` 默认 1ms；`franz` 默认 0，可用 `NoLinger` 覆写回 0）、`IdempotentWrite`（仅 `franz`）、`Partitioner`（默认 Murmur2，见「分区器」）、`Configure` / `ClientOptions`。
- **`ConsumerConfig`**：`Topic`、`Group`、`Conn`、`StartOffset`（默认 `StartAtLatest`）、`CommitInterval`（默认 0，可用 `CommitImmediate` 覆写回 0）、`MaxWait`（默认 500ms）、`MinBytes`（默认 1）、`MaxBytes`（默认 10MB）、`DrainTimeout`（默认 30s）、`DisableWatchPartitionChanges`（仅 `kafkago`）、`Configure` / `ClientOptions`。

### 分区器

有 Key 的消息落在哪个分区由 `ProducerConfig.Partitioner` 决定，全局与按 topic 覆写均可：

```go
sender, err := kafkago.NewSender(kafkago.SenderConfig{
	Conn: conn,
	Default: kafkago.ProducerConfig{
		// 与 sarama 的默认分区器一致：从旧系统迁移时，相同 Key 仍然落在相同分区。
		Partitioner: kafkago.FNV1a,
	},
})
```

- 默认是 `Murmur2`（与 Java 客户端一致）；内置算法还有 `FNV1a`。自定义算法用 `FuncPartitioner`
  包装一个函数，或实现 `Partitioner` 接口：`Partition(key []byte, n int) int`，返回 `[0, n)` 内的分区下标。
- 两个驱动用的是同一份实现（`contrib/kafkacommon`），同一个 Key 在两边的落点完全相同；
  内置算法与各自底层库的原生实现逐 Key 一致。
- **无 Key 的消息不交给内置算法**，保持驱动原有的行为（`kafkago` 随机选择、`franz` 粘性分区）。
  自定义实现会对每条消息调用，无 Key 时 `key` 为 `nil`。
- 返回值越界时按取模归一，不会让生产端 panic。实现必须并发安全，并且只由 Key 决定结果：
  同一个 Key 必须始终落在同一个分区，否则会失去顺序。
- 函数形式的分区器无法参与底层 `Writer` / `kgo.Client` 的共享，使用它的 topic 独占一份；
  内置算法与可比较的自定义类型不受影响。

### 消费滞后量

`Receiver.Lag` 查询消费组在每个分区上的滞后量，供监控采集（按采集周期定时调用）：

```go
lags, err := receiver.Lag(ctx, "order.events", "billing-service")
for _, lag := range lags {
	if lag.Lag == kafkago.NoCommittedOffset {
		continue // 这个分区在该消费组下还没有提交过位移
	}
	lagGauge.Record(ctx, lag.Lag, attribute.Int("partition", int(lag.Partition)))
}
```

- 返回目的地每个分区一项、按分区号升序的 `PartitionLag`：`High` 是高水位（下一条将被写入的位移），
  `Committed` 是消费组已提交的位移，`Lag` 等于两者之差。
- 消费组的解析与订阅一致（`Topics[destination].Group` > 参数 > `Default.Group`），逻辑名到物理 topic 的
  映射也相同，所以用任意一个配置了该集群的 `Receiver` 都能查询。
- 从未提交过位移的分区（包括消费组不存在的情况）`Committed` 与 `Lag` 都是 `NoCommittedOffset`（-1）。
  此时积压了多少取决于消费组从哪里开始消费，驱动无从得知，调用方不应把它当成满额积压。
  已提交位移超过高水位时（例如 topic 被删除重建）`Lag` 记为 0。
- topic 在集群里不存在或查询失败时返回错误。
- 每次调用都新建连接、查询完即关闭，并且只使用 `ConnConfig`。

### 订阅选项

订阅选项仅包含引擎无关的业务语义：

```go
messaging.WithGroup("billing"),                  // 消费组（也可在引擎配置中指定）
messaging.WithConcurrency(4),                    // 并发 worker 数
messaging.WithAckMode(messaging.AckManual),      // 手动确认
messaging.WithSubscribeMiddleware(myMiddleware), // 仅对该订阅生效的中间件
```

### 两个驱动之间的差异

| | `kafkago` | `franz` |
|---|---|---|
| 底层库 | segmentio/kafka-go | twmb/franz-go |
| 提交失败 | 整批重试，连续失败后放弃这批位移（消息重新投递） | 按分区处理：失去的分区直接放弃，其余重试 |
| 幂等生产 | 不支持 | 默认关闭（与 kafkago 对齐），`IdempotentWrite: true` 开启 |
| 发送前攒批 | 默认 `BatchSize=100`、`BatchTimeout=1ms`（kafka-go 自身默认 1s） | 按 `BatchBytes` + `BatchTimeout`（linger，默认 0 不攒批）切批 |
| 无 Key 消息的分区 | 每条随机选择分区 | 粘性分区：同一批次固定落在一个分区（Java 2.4+ 的默认行为） |
| 分区分配策略 | Range + RoundRobin | Range + RoundRobin（与 kafka-go / Java 默认兼容，而非 franz-go 默认的 cooperative-sticky） |

franz 驱动会**强制关闭 franz-go 自带的 autocommit**：它会在重平衡时把"已拉取但尚未处理"的
位移提交掉，破坏至少一次语义。

## Redis 引擎

`contrib/redis` 基于 go-redis v9，采用与 Kafka 驱动一致的 `Conn` + `Default` + 覆盖 map 配置模型，
三种模式各有独立的配置与构造函数，连接配置 `ConnConfig` 共用：

```go
conn := redis.ConnConfig{Addrs: []string{"127.0.0.1:6379"}}

// Streams：消费组消费，处理成功后 XACK，至少一次投递
sender, err := redis.NewStreamSender(redis.StreamSenderConfig{
	Conn:    conn,
	Default: redis.StreamProducerConfig{ApproxMaxLen: 1_000_000},
	Streams: map[string]redis.StreamProducerConfig{
		"audit": {Stream: "stream_audit_dev", ApproxMaxLen: redis.NoTrim},
	},
})
receiver, err := redis.NewStreamReceiver(redis.StreamReceiverConfig{
	Conn:    conn,
	Default: redis.StreamConsumerConfig{MinIdle: 30 * time.Second},
	Streams: map[string]redis.StreamConsumerConfig{
		"order": {Stream: "stream_order_dev", Group: "billing", StartID: redis.StartAtEarliest},
	},
})

// Pub/Sub：广播，没有确认语义，至多一次投递
sender, err := redis.NewPubSubSender(redis.PubSubSenderConfig{Conn: conn})
receiver, err := redis.NewPubSubReceiver(redis.PubSubReceiverConfig{Conn: conn})

// Shard Pub/Sub：目的地拆成多个 channel，发布端轮询、消费端全部订阅
shards := redis.ShardConfig{Shards: 8}
sender, err := redis.NewShardPubSubSender(redis.ShardPubSubSenderConfig{Conn: conn, Shards: shards})
receiver, err := redis.NewShardPubSubReceiver(redis.ShardPubSubReceiverConfig{Conn: conn, Shards: shards})
```

| | Streams | Pub/Sub | Shard Pub/Sub |
|---|---|---|---|
| 投递保证 | 至少一次：消费组 + XACK，超时未确认的消息被重新认领 | 至多一次：不在线就丢 | 至多一次 |
| `Group` | 必填（`Streams[logical].Group` > `WithGroup` > `Default.Group`），组内竞争消费 | 不支持，填了报错 | 不支持 |
| `Ack` / `Nack` | 两种确认模式都可用 | 无确认语义 | 无确认语义 |
| `Key` | 原样携带；同一消费者内按 Key 分到固定 worker 保序 | 同左 | 决定 channel：有 Key 按 Key 哈希固定分片，无 Key 轮询 |
| Redis 版本 | ≥ 6.2（XAUTOCLAIM） | 任意 | 任意 |
| Cluster | 每条 stream 落在持有它的节点 | `PUBLISH` 广播到所有节点 | 同左；每个分片 channel 一个订阅连接 |

单机、Sentinel 与 Cluster 都通过 go-redis 的 UniversalClient 支持：`Addrs` 给一个地址是单机，
给多个地址是 Cluster，配合 `MasterName` 是 Sentinel。Streams 与 Pub/Sub 同样支持顶层 `Conn` 留空、
各条目独立指定物理名与 Redis 实例 `Conn`，连接参数相同的条目自动复用同一个底层客户端。

本包的包名是 `redis`，与 go-redis 自己的包名相同。需要同时使用两者时给 go-redis 起别名，
例如 `goredis "github.com/redis/go-redis/v9"`。

### Streams

- 订阅时自动建组（`XGROUP CREATE … MKSTREAM`）。新消费组默认从最新位置开始——`Consumer.Start`
  是异步启动的，建组完成之前写入的消息不会投递；需要从头消费时在 `StreamConsumerConfig` 中设 `StartID: redis.StartAtEarliest`。
- 消息在 handler 成功（或 `ErrorHandler` 返回 nil）后 XACK。处理失败、停止时被丢弃或处理中被中断的
  消息不会被确认，空闲超过 `MinIdle`（默认 30s）后由 `XAUTOCLAIM` 重新投递；上次运行崩溃遗留的
  消息也是这样恢复的。
- 本进程正在处理中的消息不会被重复认领，慢 handler 不会被执行两次。
- 停止时与 Kafka 驱动一致：在途 handler 最长等待 `DrainTimeout`（默认 30s）。
- 空闲时的 `Stop` 最多要等一个 `Block`（默认 1s）：go-redis 无法用 ctx 取消打断正在进行的阻塞读。
  调大 `Block` 会同比延长停止延迟，需要快速停止就把它控制在秒级以内。
- stream 不会淘汰已确认的消息：用 `MaxLen` / `ApproxMaxLen` 在发送时裁剪（覆盖回不裁剪用 `NoTrim`），否则它会无限增长。
- 停止后，名下已经没有未确认消息的消费者会从消费组里删除；有遗留的会保留，留给 `XAUTOCLAIM` 认领。

### Pub/Sub 与 Shard Pub/Sub

- `PUBLISH` 只有一个字符串参数，所以 Key 与 Headers 被打包进一个带版本号的二进制信封；不是本库
  编码的消息（例如 redis-cli 直接 `PUBLISH` 的内容）整段作为消息体透传。
- 没有订阅者时消息直接丢弃；连接断开时 go-redis 会自动重连并重新订阅，断线期间的消息会丢失。
- 订阅时会同步等到服务端对 `SUBSCRIBE` 的确认再开始投递：地址写错、鉴权失败等连接问题在
  `Consumer.Start` 时作为错误返回，而不是被后台重连循环吞掉、让消费者无声空转。运行中的断线仍由
  go-redis 自动重连处理。
- Shard Pub/Sub 的分片 channel 通过 `ShardConfig` 配置，收发两端共用同一份即可保持一致：
  - `Shards: n`：`<目的地>#0` … `<目的地>#n-1`；
  - `Channels: map[string][]string{"order.events": {"order-events-a", "order-events-b"}}`：显式指定，
    优先于 `Shards`。没有登记的目的地回退到 `Shards`；两者都没有时发送 / 订阅报错。
- 消息的 `Destination` 始终是逻辑目的地（这样 DLQ 的 `<目的地>.DLT` 才正确），实际收到消息的
  物理名称通过 `redis.Stream(msg)`（Streams）或 `redis.Channel(msg)`（Pub/Sub）读取。
- Cluster 下 `PUBLISH` 会广播到所有节点，分片不会降低节点上的扇出负载，作用是把一个目的地的
  订阅连接分散到多个节点上。

### 配置项

- **`ConnConfig`**：`Addrs`、`MasterName`、`ClientID`、`Username`、`Password`、`DB`（仅单机 / Sentinel）、`TLS`、`PoolSize`、`DialTimeout`（默认 5s）、`Client`（注入外部 `goredis.UniversalClient`）、`Logger`。
- **Streams**：`StreamProducerConfig`（`Stream`、`Conn`、`MaxLen`、`ApproxMaxLen`）、`StreamConsumerConfig`（`Stream`、`Group`、`Conn`、`StartID`、`ConsumerName`、`MinIdle`、`Block`、`ReadCount`、`DrainTimeout`）。
- **Pub/Sub & Shard Pub/Sub**：`PubSubProducerConfig`（`Channel`、`Conn`）、`PubSubConsumerConfig`（`Channel`、`Conn`、`DrainTimeout`）、`ShardConfig`（`Shards`、`Channels`）。
- **消息元数据**：`redis.Stream(msg)`、`redis.StreamID(msg)`、`redis.Timestamp(msg)`（Streams）、`redis.Channel(msg)`（Pub/Sub）。

`go-redis` 钉在 v9.22.0：v9.23 起要求 Go 1.26，`go get ...@latest` 会悄悄抬高模块的 Go 版本。

## 链路追踪

扩展模块 `contrib/otel` 提供 OpenTelemetry 中间件，把发送与消费接入同一条链路。它与引擎无关，
Kafka、Redis 都可以用：

```go
import "github.com/lynxland/messaging-go/contrib/otel"

tracing := otel.NewTracing(otel.WithSystem("kafka")) // 默认使用全局 TracerProvider 与 Propagator
producer, err := messaging.NewProducer(sender, messaging.WithSendMiddleware(tracing.Send()))
consumer, err := messaging.NewConsumer(receiver, messaging.WithConsumeMiddleware(tracing.Consume()))
```

| | 发送中间件 `tracing.Send()` | 消费中间件 `tracing.Consume()` |
|---|---|---|
| span | `send <目的地>`，Producer | `process <目的地>`，Consumer |
| 链路上下文 | 注入每条消息的 Headers（`traceparent` 等） | 从 Headers 提取，作为 span 的 link |
| 属性 | `messaging.system`、`messaging.operation.type=send`、`messaging.destination.name`、`messaging.message.id`（单条）或 `messaging.batch.message_count`（批量） | `messaging.system`、`messaging.operation.type=process`、`messaging.destination.name`、`messaging.message.id` |
| 失败 | 异常事件、`error.type`、Error 状态 | 同左 |

- 属性名遵循 OpenTelemetry 消息语义约定的现行版本（v1.27 起），集中定义在 `semconv.go`。
- 消费 span 关联（link）到发送 span，而不是作为它的子 span：消费端通常运行在自己的上下文里。
- 已经带着链路上下文的消息（例如上游创建时就注入过）不会被覆盖，发送 span 会关联到它原有的上下文。
- 消息体不会被记录到 span 里。

可选项：`WithClientID`（`messaging.client.id`）、`WithBodySize`（`messaging.message.body.size`）、
`WithAttributes`（追加引擎相关属性）、`WithTracerProvider`、`WithPropagator`。例如给 Kafka 加上分区号：

```go
tracing := otel.NewTracing(
	otel.WithSystem("kafka"),
	otel.WithAttributes(func(_ context.Context, msg *messaging.Message) []attribute.KeyValue {
		if p, ok := kafkago.Partition(msg); ok {
			return []attribute.KeyValue{attribute.Int("messaging.destination.partition.id", int(p))}
		}
		return nil
	}),
)
```

## 用内存引擎写测试

`memory.NewBroker()` 同时实现了 `Sender` 与 `Receiver`，不需要任何外部服务：

```go
broker := memory.NewBroker()
producer, _ := messaging.NewProducer(broker)
consumer, _ := messaging.NewConsumer(broker)
_ = messaging.SubscribeTyped[OrderCreated](consumer, "orders", func(ctx context.Context, msg *messaging.TypedMessage[OrderCreated]) error {
	got <- msg.Payload
	return nil
}, messaging.WithGroup("test"))
go func() { _ = consumer.Start(ctx) }()

// 同一目的地有多个消费组时，先等它们注册完成再发送。
_ = broker.WaitSubscribed(ctx, "orders", 1)
_ = producer.MarshalAndSend(ctx, "orders", OrderCreated{ID: "o-1"})
```

语义：同一"目的地 + 消费组"是一个队列（组内竞争消费）；不同消费组各自收到全部消息；
尚无订阅者时发送的消息由第一个订阅者接收；`handler` 返回 `error` 则 `Receive` 返回该错误。

## 本地开发与测试

仓库根目录的 `go.work` 把根模块、各个 contrib 模块和示例模块组成了一个工作区，
在仓库里对任何一个模块的改动都会立即被其他模块用到，不需要先发布。

### 质量门禁

克隆后先启用 git hooks（`core.hooksPath` 不随仓库走，每个克隆都要做一次）：

```bash
go run ./tools/check install   # 提交前自动跑快速检查，推送前自动跑全量检查
```

`tools/check` 是唯一的质量门禁入口，也可以手动运行：

```bash
go run ./tools/check -fast     # gofmt / go vet / go build
go run ./tools/check           # 以上 + 单元测试 + 竞态检测 + 各模块脱离工作区的 standalone vet
```

最后一项专门抓跨模块的不兼容：子模块的集成测试引用了根模块 `internal/` 包的 API，
`go build` 不编译 `_test` 文件抓不到它。它红了通常说明某个 contrib 的 `go.mod` 对根模块或
`contrib/kafkacommon` 的引用落后于本地改动——按下面「发布流程」的两步走：先推被引用的模块，
再 `go run ./tools/check bump <commit 或 tag>`。

需要真实服务的集成测试不在门禁里，见下一节。

### 单元测试与集成测试

```bash
# 单元测试（不需要 Kafka / Redis）
go test ./...                                          # 只跑根模块
go test github.com/lynxland/messaging-go/...   # 跑工作区里的全部模块
cd contrib/kafkago && go test ./...                    # 只跑某个模块

# Kafka 集成测试：需要指定 broker。每个驱动模块自带入口，跑的是 internal/inttest 里同一套场景
MESSAGING_KAFKA_BROKERS=127.0.0.1:9092 \
  go test github.com/lynxland/messaging-go/contrib/... -run TestIntegration -count=1 -v
MESSAGING_KAFKA_VERBOSE=1 ...                          # 额外输出驱动的内部日志

# Redis 集成测试：需要 Redis >= 6.2。contrib/redis 的单元测试用 miniredis，不需要服务；
# 集成测试对真实服务器跑同一套场景，并对 Streams / Pub/Sub / Shard Pub/Sub 各跑一遍驱动契约
MESSAGING_REDIS_ADDR=127.0.0.1:6379 \
  go test github.com/lynxland/messaging-go/contrib/redis -run TestIntegration -count=1 -v
MESSAGING_REDIS_VERBOSE=1 ...                          # 额外输出引擎内部的日志

# 驱动模块必须能脱离工作区独立构建：业务方引用它时就是这种状态
cd contrib/kafkago && GOWORK=off go build ./...
```

注意 `./...` 只覆盖当前所在的模块：在仓库根目录执行 `go test ./...` 不会跑到 `contrib/` 和
`examples/`，跨模块要用完整的模块路径模式。集成测试会创建带 `mgo-it-` 前缀的 topic、消费组与
stream，并在结束时尽力删除。

**驱动契约**（`internal/inttest`）是每个引擎驱动都必须满足的行为，新增引擎时接入 `inttest.Run`
即可自动获得：

- `NoGoroutineLeak`：Sender / Receiver 关闭后不遗留 goroutine。驱动自建的连接池、后台协程必须在
  `Close` 时一并释放，否则长期运行的进程会持续累积。这个场景曾抓到 kafkago 的 Transport 泄漏。
- `UnreachableAtStartFails`（可选）：对"连接失败即不可恢复"的引擎，启动时引擎不可达必须让
  `Consumer.Start` 返回错误。Redis 的 Pub/Sub 需要它；Kafka 的 broker 短暂不可达是正常运维事件，
  驱动应无限重试，所以不接入。
- 可选的能力场景：驱动在 `Driver` 上接入 `Lag`（消费滞后量）或 `PartitionOf`（自定义分区器下 Key 的
  期望落点）后，自动获得对应的场景。两个 Kafka 驱动都接了。

示例程序（`examples` 是独立模块，用 `replace` 指向仓库内的本地模块，克隆后可直接运行）：

```bash
go run ./examples/producer          # 每秒发送一条订单事件
go run ./examples/consumer          # KAFKA_DRIVER=franz 可切换驱动
go run ./examples/redis-producer    # 每秒发送一条订单事件，REDIS_MODE=stream|pubsub|shardpubsub
go run ./examples/redis-consumer    # 同上；Pub/Sub 模式不需要消费组
```

### 发布流程

发布靠打 tag。根模块的 tag 是 `vX.Y.Z`，`contrib/` 下的模块是 `contrib/<模块名>/vX.Y.Z`
（Go 按 tag 的目录前缀识别子目录模块），都打在 `main` 的同一个提交上：

```bash
git tag -a v0.1.0 -m "v0.1.0"
git tag -a contrib/kafkacommon/v0.1.0 -m "contrib/kafkacommon/v0.1.0"
git tag -a contrib/kafkago/v0.1.0 -m "contrib/kafkago/v0.1.0"
git push origin v0.1.0 contrib/kafkacommon/v0.1.0 contrib/kafkago/v0.1.0
```

业务方按 tag 引用：

```bash
go get github.com/lynxland/messaging-go@v0.1.0
go get github.com/lynxland/messaging-go/contrib/kafkago@v0.1.0
```

会被其他模块引用的有两个：根模块，以及 `contrib/kafkacommon`（`kafkago` / `franz` 依赖它）。
其余模块的 `go.mod` 引用的都是它们的**已发布版本**，所以有改动时按这个顺序发布：
合并到 `main` → 打 tag → 把各子模块里对它们的引用升到这个 tag → 给其余 contrib 模块打 tag。
引用不升上去，业务方引用 contrib 模块时拿到的就是旧的根模块；用到根模块新包的测试代码
也只能在仓库内运行，脱离工作区会找不到这个包——门禁的 standalone vet 会在推送前拦住它。

升级引用用 `tools/check bump`（在 `GOWORK=off` 下操作：工作区开启时 `go.work` 接管解析、`go.mod` 不会变）：

```bash
go run ./tools/check bump vX.Y.Z        # 或 main 上的提交
```

它先向 go 查询每个被引用的模块在这个提交上的版本——模块自己的 tag 指向它时是 tag 名，否则是伪版本
（各模块的 tag 版本号不必一致）——再用 `go mod edit` 写进各子模块的 `go.mod` 并执行 `go mod tidy`。
用 `go mod edit` 而不是 `go get`，是因为新模块首次发布前各 `go.mod` 里留着解析不到的占位版本，
`go get` 一加载模块图就会失败。全部版本解析成功之前它不改任何文件。解析要从远端拉取提交，
本机需要能把 `github.com/lynxland/*` 当私有模块处理（`GOPRIVATE`）。

不打 tag 也可以直接引用 `main` 上的提交（解析为伪版本 `v0.1.1-0.<时间>-<hash>`），
适合在两个正式版本之间同步 contrib 模块；对外发布仍以 tag 为准。

**根模块或 `contrib/kafkacommon` 的改动涉及两步推送，中间那一次门禁会红**：版本只能解析远程上
已有的提交，所以必须先把这些改动推上去，才能升其余模块的引用；而第一步推上去之后、引用升上去之前，
standalone vet 恰好是红的。这是流程固有的，不是出错：

```bash
# 1. 被引用模块的改动：pre-push 会在 standalone vet 红于"引用落后"，这是预期的，用 --no-verify 推这一次
git push --no-verify origin main
# 2. 升引用（commit 必须已在远程，bump 会校验），然后正常提交推送，门禁全绿
go run ./tools/check bump <commit 或 tag>
git add <各 go.mod / go.sum> && git commit && git push
```

`--no-verify` 只允许出现在第 1 步。拿不准的时候让门禁拦住，不要绕过。

## 许可证

[Apache License 2.0](LICENSE)
