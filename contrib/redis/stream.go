package redis

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/lynxland/messaging-go"
)

const (
	// defaultStreamBlock 是 XREADGROUP 的默认阻塞时长，也是空闲时两次拉取之间的最长间隔。
	defaultStreamBlock = time.Second
	// defaultStreamReadCount 是单次 XREADGROUP / XAUTOCLAIM 默认最多取回的条目数。
	defaultStreamReadCount = 100
	// defaultMinIdle 是消息投递出去多久还没有被确认才允许被重新认领，默认与排空超时一致。
	defaultMinIdle = 30 * time.Second
	// claimMaxPages 限制一次认领最多翻多少页，防止游标异常时无限循环。
	claimMaxPages = 1000
)

// StartID 是新建消费组时的起始 ID：消费组只投递这个 ID 之后写入的条目。
type StartID string

const (
	// StartAtLatest 从最新位置开始（默认）：建组之前已经在 stream 里的消息不会投递。
	StartAtLatest StartID = "$"
	// StartAtEarliest 从最早位置开始：建组之前的消息也会投递。
	StartAtEarliest StartID = "0"
)

// StreamProducerConfig 描述 Streams 生产端的发送参数，由 StreamSenderConfig.Default（全局兜底）
// 与 StreamSenderConfig.Streams（按逻辑名覆写）共用。零值表示继承全局或库默认。
type StreamProducerConfig struct {
	// Stream 是真实物理 stream 名，仅在 StreamSenderConfig.Streams 中有效；为空时使用逻辑名。
	Stream string
	// Conn 覆盖该 stream 使用的 Redis 实例，仅在 StreamSenderConfig.Streams 中有效；为 nil 时复用全局 Conn。
	Conn *ConnConfig
	// MaxLen 发送时精确裁剪到最多 n 条（XADD MAXLEN n），0 不裁剪；
	// 在 Streams 中覆写全局上限回不裁剪时请使用 NoTrim。不可与 ApproxMaxLen 在同一配置中同时 > 0。
	MaxLen int64
	// ApproxMaxLen 发送时近似裁剪到约 n 条（XADD MAXLEN ~ n），开销更小，0 不裁剪；
	// 在 Streams 中覆写全局上限回不裁剪时请使用 NoTrim。
	ApproxMaxLen int64
}

// StreamSenderConfig 配置 Streams 生产端。Conn 与 Default 均可留空。
type StreamSenderConfig struct {
	Conn    ConnConfig
	Default StreamProducerConfig
	Streams map[string]StreamProducerConfig
}

// StreamConsumerConfig 描述 Streams 消费端的拉取与认领参数，由 StreamReceiverConfig.Default（全局兜底）
// 与 StreamReceiverConfig.Streams（按逻辑名覆写）共用。零值表示继承全局或库默认。
type StreamConsumerConfig struct {
	// Stream 是真实物理 stream 名，仅在 StreamReceiverConfig.Streams 中有效；为空时使用逻辑名。
	Stream string
	// Group 是消费组名。解析优先级：Streams[logical].Group > Subscribe 的 WithGroup > Default.Group。
	Group string
	// Conn 覆盖该 stream 使用的 Redis 实例，仅在 StreamReceiverConfig.Streams 中有效；为 nil 时复用全局 Conn。
	Conn *ConnConfig
	// StartID 是新建消费组时的起始 ID，默认 StartAtLatest；已建组的消费组不受影响。
	StartID StartID
	// ConsumerName 是消费者在消费组里的名字，为空时自动生成（进程号 + 随机数）。
	ConsumerName string
	// MinIdle 是消息投递出去多久仍未确认才允许被 XAUTOCLAIM 重新认领，默认 30s。
	MinIdle time.Duration
	// Block 是 XREADGROUP 的阻塞时长，默认 1s。
	//
	// go-redis 无法用 ctx 取消打断正在进行的阻塞读，所以空闲时 Stop 最多要等一个 Block
	// 才能返回；调大 Block 会同比延长 Stop 的延迟。需要更快的停止就把它控制在秒级以内。
	// Stop 传入的 ctx 超时只是让 Stop 不再等待，不会缩短底层读的退出时间。
	Block time.Duration
	// ReadCount 是单次 XREADGROUP / XAUTOCLAIM 最多取回的条目数，默认 100。
	ReadCount int64
	// DrainTimeout 是停止时等待在途 handler 的最长时间，默认 30s。
	DrainTimeout time.Duration
}

// StreamReceiverConfig 配置 Streams 消费端。Conn 与 Default 均可留空。
type StreamReceiverConfig struct {
	Conn    ConnConfig
	Default StreamConsumerConfig
	Streams map[string]StreamConsumerConfig
}

type resolvedStreamProducer struct {
	client         goredis.UniversalClient
	physicalStream string
	maxLen         int64
	approxMaxLen   int64
}

func resolveStreamProducerDefault(p StreamProducerConfig) (resolvedStreamProducer, error) {
	if p.Stream != "" {
		return resolvedStreamProducer{}, fmt.Errorf("messaging/redis: Default.Stream must be empty (set physical stream in Streams)")
	}
	if p.Conn != nil {
		return resolvedStreamProducer{}, fmt.Errorf("messaging/redis: Default.Conn must be nil (set default Redis in StreamSenderConfig.Conn)")
	}
	return mergeStreamProducer(resolvedStreamProducer{}, p)
}

func mergeStreamProducer(base resolvedStreamProducer, ov StreamProducerConfig) (resolvedStreamProducer, error) {
	if ov.MaxLen < 0 && ov.MaxLen != NoTrim {
		return resolvedStreamProducer{}, fmt.Errorf("messaging/redis: MaxLen must be non-negative or NoTrim, got %d", ov.MaxLen)
	}
	if ov.ApproxMaxLen < 0 && ov.ApproxMaxLen != NoTrim {
		return resolvedStreamProducer{}, fmt.Errorf("messaging/redis: ApproxMaxLen must be non-negative or NoTrim, got %d", ov.ApproxMaxLen)
	}
	if ov.MaxLen > 0 && ov.ApproxMaxLen > 0 {
		return resolvedStreamProducer{}, fmt.Errorf("messaging/redis: MaxLen and ApproxMaxLen cannot both be positive")
	}

	out := base
	switch {
	case ov.ApproxMaxLen == NoTrim:
		out.approxMaxLen = 0
		if ov.MaxLen == 0 {
			out.maxLen = 0
		}
	case ov.ApproxMaxLen > 0:
		out.approxMaxLen = ov.ApproxMaxLen
		out.maxLen = 0
	}
	switch {
	case ov.MaxLen == NoTrim:
		out.maxLen = 0
		if ov.ApproxMaxLen == 0 {
			out.approxMaxLen = 0
		}
	case ov.MaxLen > 0:
		out.maxLen = ov.MaxLen
		out.approxMaxLen = 0
	}
	return out, nil
}

func (p resolvedStreamProducer) xAddArgs(stream string, m *messaging.Message) *goredis.XAddArgs {
	args := &goredis.XAddArgs{Stream: stream, Values: encodeStreamEntry(m)}
	switch {
	case p.approxMaxLen > 0:
		args.MaxLen, args.Approx = p.approxMaxLen, true
	case p.maxLen > 0:
		args.MaxLen = p.maxLen
	}
	return args
}

// StreamSender 使用 Redis Streams（XADD）发送消息，支持按逻辑名映射到不同物理 stream、实例与裁剪配置。
type StreamSender struct {
	pool       *clientPool
	hasDefault bool
	def        resolvedStreamProducer
	routes     map[string]resolvedStreamProducer
}

var _ messaging.Sender = (*StreamSender)(nil)

// NewStreamSender 创建 Streams 模式的生产端。
func NewStreamSender(cfg StreamSenderConfig) (*StreamSender, error) {
	hasDefault := hasConn(cfg.Conn)
	if !hasDefault && len(cfg.Streams) == 0 {
		return nil, ErrNoAddrs
	}
	base, err := resolveStreamProducerDefault(cfg.Default)
	if err != nil {
		return nil, err
	}

	pool := newClientPool()
	var defaultConn resolvedConn
	if hasDefault {
		defaultConn, err = resolveConn(cfg.Conn)
		if err != nil {
			return nil, err
		}
		base.client = pool.acquire(defaultConn)
	}

	var routes map[string]resolvedStreamProducer
	if len(cfg.Streams) > 0 {
		routes = make(map[string]resolvedStreamProducer, len(cfg.Streams))
		for logical, ov := range cfg.Streams {
			if logical == "" {
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: logical stream name must not be empty")
			}
			var streamConn resolvedConn
			switch {
			case ov.Conn != nil:
				streamConn, err = resolveConn(*ov.Conn)
				if err != nil {
					_ = pool.Close()
					return nil, fmt.Errorf("messaging/redis: stream %q: %w", logical, err)
				}
			case hasDefault:
				streamConn = defaultConn
			default:
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: stream %q: %w", logical, ErrNoAddrs)
			}
			merged, err := mergeStreamProducer(base, ov)
			if err != nil {
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: stream %q: %w", logical, err)
			}
			merged.client = pool.acquire(streamConn)
			merged.physicalStream = logical
			if ov.Stream != "" {
				merged.physicalStream = ov.Stream
			}
			routes[logical] = merged
		}
	}

	return &StreamSender{
		pool:       pool,
		hasDefault: hasDefault,
		def:        base,
		routes:     routes,
	}, nil
}

// Send 把每条消息 XADD 到 destination 对应的物理 stream，返回 nil 表示 Redis 已确认写入。
func (s *StreamSender) Send(ctx context.Context, destination string, msgs ...*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	target := s.def
	physicalStream := destination
	if route, ok := s.routes[destination]; ok {
		target = route
		physicalStream = route.physicalStream
	} else if !s.hasDefault {
		return fmt.Errorf("%w: %q", ErrUnknownDestination, destination)
	}

	for _, m := range msgs {
		if m == nil {
			return messaging.ErrNilMessage
		}
	}
	if len(msgs) == 1 {
		if err := target.client.XAdd(ctx, target.xAddArgs(physicalStream, msgs[0])).Err(); err != nil {
			return fmt.Errorf("messaging/redis: add message to stream %s: %w", physicalStream, err)
		}
		return nil
	}
	cmds, err := target.client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for _, m := range msgs {
			pipe.XAdd(ctx, target.xAddArgs(physicalStream, m))
		}
		return nil
	})
	if err == nil {
		for _, cmd := range cmds {
			if cmd.Err() != nil {
				err = cmd.Err()
				break
			}
		}
	}
	if err != nil {
		return fmt.Errorf("messaging/redis: add %d message(s) to stream %s: %w", len(msgs), physicalStream, err)
	}
	return nil
}

// Close 关闭全部自建的底层客户端（外部注入的客户端不会关闭）。重复调用幂等。
func (s *StreamSender) Close() error {
	return s.pool.Close()
}

type resolvedStreamConsumer struct {
	client         goredis.UniversalClient
	logger         *slog.Logger
	physicalStream string
	explicitGroup  string
	defaultGroup   string
	startID        StartID
	consumerName   string
	minIdle        time.Duration
	block          time.Duration
	readCount      int64
	drainTimeout   time.Duration
}

func resolveStreamConsumerDefault(c StreamConsumerConfig) (resolvedStreamConsumer, error) {
	if c.Stream != "" {
		return resolvedStreamConsumer{}, fmt.Errorf("messaging/redis: Default.Stream must be empty (set physical stream in Streams)")
	}
	if c.Conn != nil {
		return resolvedStreamConsumer{}, fmt.Errorf("messaging/redis: Default.Conn must be nil (set default Redis in StreamReceiverConfig.Conn)")
	}
	base := resolvedStreamConsumer{
		defaultGroup: c.Group,
		startID:      StartAtLatest,
		minIdle:      defaultMinIdle,
		block:        defaultStreamBlock,
		readCount:    defaultStreamReadCount,
		drainTimeout: defaultDrainTimeout,
	}
	return mergeStreamConsumer(base, c, true)
}

func mergeStreamConsumer(base resolvedStreamConsumer, ov StreamConsumerConfig, isDefault bool) (resolvedStreamConsumer, error) {
	out := base
	if !isDefault && ov.Group != "" {
		out.explicitGroup = ov.Group
	}
	if ov.StartID != "" {
		out.startID = ov.StartID
	}
	if ov.ConsumerName != "" {
		out.consumerName = ov.ConsumerName
	}
	if ov.MinIdle < 0 {
		return resolvedStreamConsumer{}, fmt.Errorf("messaging/redis: MinIdle must be positive, got %s", ov.MinIdle)
	}
	if ov.MinIdle > 0 {
		out.minIdle = ov.MinIdle
	}
	if ov.Block < 0 {
		return resolvedStreamConsumer{}, fmt.Errorf("messaging/redis: Block must be positive, got %s", ov.Block)
	}
	if ov.Block > 0 {
		out.block = ov.Block
	}
	if ov.ReadCount < 0 {
		return resolvedStreamConsumer{}, fmt.Errorf("messaging/redis: ReadCount must be positive, got %d", ov.ReadCount)
	}
	if ov.ReadCount > 0 {
		out.readCount = ov.ReadCount
	}
	if ov.DrainTimeout < 0 {
		return resolvedStreamConsumer{}, fmt.Errorf("messaging/redis: DrainTimeout must be positive, got %s", ov.DrainTimeout)
	}
	if ov.DrainTimeout > 0 {
		out.drainTimeout = ov.DrainTimeout
	}
	return out, nil
}

func (c resolvedStreamConsumer) resolveGroup(subGroup string) string {
	if c.explicitGroup != "" {
		return c.explicitGroup
	}
	if subGroup != "" {
		return subGroup
	}
	return c.defaultGroup
}

// StreamReceiver 使用消费组（XREADGROUP）消费 stream，消息处理成功后 XACK。
type StreamReceiver struct {
	pool       *clientPool
	hasDefault bool
	def        resolvedStreamConsumer
	routes     map[string]resolvedStreamConsumer
}

var _ messaging.Receiver = (*StreamReceiver)(nil)

// NewStreamReceiver 创建 Streams 模式的消费端。
func NewStreamReceiver(cfg StreamReceiverConfig) (*StreamReceiver, error) {
	hasDefault := hasConn(cfg.Conn)
	if !hasDefault && len(cfg.Streams) == 0 {
		return nil, ErrNoAddrs
	}
	base, err := resolveStreamConsumerDefault(cfg.Default)
	if err != nil {
		return nil, err
	}

	pool := newClientPool()
	var defaultConn resolvedConn
	if hasDefault {
		defaultConn, err = resolveConn(cfg.Conn)
		if err != nil {
			return nil, err
		}
		base.client = pool.acquire(defaultConn)
		base.logger = defaultConn.logger
	}

	var routes map[string]resolvedStreamConsumer
	if len(cfg.Streams) > 0 {
		routes = make(map[string]resolvedStreamConsumer, len(cfg.Streams))
		for logical, ov := range cfg.Streams {
			if logical == "" {
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: logical stream name must not be empty")
			}
			var streamConn resolvedConn
			switch {
			case ov.Conn != nil:
				streamConn, err = resolveConn(*ov.Conn)
				if err != nil {
					_ = pool.Close()
					return nil, fmt.Errorf("messaging/redis: stream %q: %w", logical, err)
				}
			case hasDefault:
				streamConn = defaultConn
			default:
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: stream %q: %w", logical, ErrNoAddrs)
			}
			merged, err := mergeStreamConsumer(base, ov, false)
			if err != nil {
				_ = pool.Close()
				return nil, fmt.Errorf("messaging/redis: stream %q: %w", logical, err)
			}
			merged.client = pool.acquire(streamConn)
			merged.logger = streamConn.logger
			merged.physicalStream = logical
			if ov.Stream != "" {
				merged.physicalStream = ov.Stream
			}
			routes[logical] = merged
		}
	}

	return &StreamReceiver{
		pool:       pool,
		hasDefault: hasDefault,
		def:        base,
		routes:     routes,
	}, nil
}

func (r *StreamReceiver) resolveSubscription(logical string) (resolvedStreamConsumer, string, error) {
	if c, ok := r.routes[logical]; ok {
		return c, c.physicalStream, nil
	}
	if !r.hasDefault {
		return resolvedStreamConsumer{}, "", fmt.Errorf("%w: %q", ErrUnknownDestination, logical)
	}
	return r.def, logical, nil
}

// Receive 实现 messaging.Receiver：订阅期间持续拉取并投递消息，直到 ctx 被取消。
//
// 投递保证是至少一次：handler 成功（或 ErrorHandler 返回 nil）后 XACK；处理失败、停止时被丢弃
// 或处理中被中断的消息不会被确认，空闲超过 MinIdle 之后由 XAUTOCLAIM 重新投递。
func (r *StreamReceiver) Receive(ctx context.Context, sub messaging.Subscription, handler messaging.HandlerFunc) error {
	cfg, physicalStream, err := r.resolveSubscription(sub.Destination)
	if err != nil {
		return err
	}
	group := cfg.resolveGroup(sub.Group)
	if group == "" {
		return fmt.Errorf("%w: destination %q", ErrGroupRequired, sub.Destination)
	}
	if err := ensureGroup(ctx, cfg.client, physicalStream, group, cfg.startID); err != nil {
		return err
	}
	consumer := consumerName(cfg.consumerName)
	// 订阅结束后清理本消费者，避免消费组里堆积早已退出的消费者。
	defer deleteConsumer(cfg.client, cfg.logger, physicalStream, group, consumer)

	p := &streamPump{
		cfg:            cfg,
		logicalDest:    sub.Destination,
		physicalStream: physicalStream,
		group:          group,
		consumer:       consumer,
		inflight:       newInflightSet(),
	}
	return runWorkers(ctx, handler, sub.Concurrency, cfg.drainTimeout, p.run)
}

// Close 关闭全部自建的底层客户端（外部注入的客户端不会关闭）。重复调用幂等。
func (r *StreamReceiver) Close() error {
	return r.pool.Close()
}

// ensureGroup 创建消费组（连同 stream），已存在时什么都不做。
func ensureGroup(ctx context.Context, client goredis.UniversalClient, stream, group string, start StartID) error {
	err := client.XGroupCreateMkStream(ctx, stream, group, string(start)).Err()
	if err == nil || goredis.HasErrorPrefix(err, "BUSYGROUP") {
		return nil
	}
	return fmt.Errorf("messaging/redis: create consumer group %q on stream %q: %w", group, stream, err)
}

func consumerName(explicit string) string {
	if explicit != "" {
		return explicit
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("messaging-%d-%x", os.Getpid(), b)
}

// deleteConsumer 在订阅结束后把本消费者从消费组里删掉，避免消费组里堆积早已退出的消费者。
//
// 仅当它名下已经没有未确认的消息时才删除：删除消费者会连带影响它名下的待确认消息，而处理失败、
// 停止时被丢弃的消息正是留在那里等待重新投递的。有遗留时保留消费者，这些消息之后由 XAUTOCLAIM 认领。
// 尽力而为：失败只记日志。
func deleteConsumer(client goredis.UniversalClient, logger *slog.Logger, stream, group, consumer string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pending, err := client.XPendingExt(ctx, &goredis.XPendingExtArgs{
		Stream:   stream,
		Group:    group,
		Start:    "-",
		End:      "+",
		Count:    1,
		Consumer: consumer,
	}).Result()
	if err != nil || len(pending) > 0 {
		if err != nil && !isGone(err) {
			logger.WarnContext(ctx, "redis: inspect pending messages of stream consumer",
				slog.String("stream", stream),
				slog.String("group", group),
				slog.String("consumer", consumer),
				slog.Any("error", err),
			)
		}
		return
	}
	if err := client.XGroupDelConsumer(ctx, stream, group, consumer).Err(); err != nil && !isGone(err) {
		logger.WarnContext(ctx, "redis: delete stream consumer",
			slog.String("stream", stream),
			slog.String("group", group),
			slog.String("consumer", consumer),
			slog.Any("error", err),
		)
	}
}

// isGone 判断错误是否只是因为 stream 或消费组已经不存在（例如运维清理过），这类情况无需告警。
func isGone(err error) bool {
	return goredis.HasErrorPrefix(err, "NOGROUP") || strings.Contains(err.Error(), "requires the key to exist")
}

// streamPump 是一次订阅的拉取循环。
type streamPump struct {
	cfg            resolvedStreamConsumer
	logicalDest    string
	physicalStream string
	group          string
	consumer       string
	inflight       *inflightSet
}

// run 持续拉取新消息，并定期认领遗留的未确认消息。ctx 被取消或被要求停止时返回 nil。
func (p *streamPump) run(ctx context.Context, dispatch func(*messaging.Message) bool) error {
	// 启动时先认领上次运行遗留的，之后每隔 MinIdle 认领一次。
	if !p.claim(ctx, dispatch) {
		return nil
	}
	claimTicker := time.NewTicker(p.cfg.minIdle)
	defer claimTicker.Stop()

	backoff := initialBackoff
	for {
		res, err := p.cfg.client.XReadGroup(ctx, &goredis.XReadGroupArgs{
			Group:    p.group,
			Consumer: p.consumer,
			Streams:  []string{p.physicalStream, ">"},
			Count:    p.cfg.readCount,
			Block:    p.cfg.block,
		}).Result()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			switch {
			case errors.Is(err, goredis.Nil):
				// 阻塞超时，没有新消息。
			case goredis.HasErrorPrefix(err, "NOGROUP"):
				// 消费组被删除了：重建后继续。
				if err := ensureGroup(ctx, p.cfg.client, p.physicalStream, p.group, p.cfg.startID); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
			default:
				p.cfg.logger.WarnContext(ctx, "redis: read from stream failed, retrying",
					slog.String("stream", p.physicalStream),
					slog.Any("error", err),
				)
				if !sleepCtx(ctx, backoff) {
					return nil
				}
				backoff = min(2*backoff, maxBackoff)
			}
		} else {
			backoff = initialBackoff
			for _, s := range res {
				for _, xm := range s.Messages {
					if !dispatch(p.message(xm)) {
						return nil
					}
				}
			}
		}

		select {
		case <-claimTicker.C:
			if !p.claim(ctx, dispatch) {
				return nil
			}
		default:
		}
	}
}

// message 把 stream 条目转换为消息并绑定确认句柄：Ack 即 XACK。
func (p *streamPump) message(xm goredis.XMessage) *messaging.Message {
	msg := decodeStreamEntry(p.logicalDest, p.physicalStream, xm)
	p.inflight.add(xm.ID)
	msg.SetAcknowledger(messaging.AcknowledgerFunc(func(ctx context.Context) error {
		p.inflight.remove(xm.ID)
		if err := p.cfg.client.XAck(ctx, p.physicalStream, p.group, xm.ID).Err(); err != nil {
			return fmt.Errorf("messaging/redis: ack %s@%s: %w", p.physicalStream, xm.ID, err)
		}
		return nil
	}))
	return msg
}

// claim 认领空闲超过 MinIdle 的未确认消息并投递：上次运行崩溃、停止时被丢弃或处理失败后遗留的消息
// 由此重新投递。本进程正在处理中的条目会被跳过，避免慢 handler 被重复执行。
// 返回 false 表示正在停止。
func (p *streamPump) claim(ctx context.Context, dispatch func(*messaging.Message) bool) bool {
	start := "0-0"
	for range claimMaxPages {
		msgs, next, err := p.cfg.client.XAutoClaim(ctx, &goredis.XAutoClaimArgs{
			Stream:   p.physicalStream,
			Group:    p.group,
			Consumer: p.consumer,
			MinIdle:  p.cfg.minIdle,
			Start:    start,
			Count:    p.cfg.readCount,
		}).Result()
		if err != nil {
			if ctx.Err() == nil {
				p.cfg.logger.WarnContext(ctx, "redis: claim pending messages failed",
					slog.String("stream", p.physicalStream),
					slog.Any("error", err),
				)
			}
			return ctx.Err() == nil
		}
		for _, xm := range msgs {
			if p.inflight.has(xm.ID) {
				continue
			}
			if !dispatch(p.message(xm)) {
				return false
			}
		}
		// 游标回到 0-0 表示这一轮扫描完了。
		if next == "0-0" {
			return true
		}
		start = next
	}
	return true
}

// inflightSet 记录本进程已投递、尚未确认的条目 ID。
type inflightSet struct {
	mu sync.Mutex
	m  map[string]struct{}
}

func newInflightSet() *inflightSet {
	return &inflightSet{m: make(map[string]struct{})}
}

func (s *inflightSet) add(id string) {
	s.mu.Lock()
	s.m[id] = struct{}{}
	s.mu.Unlock()
}

func (s *inflightSet) remove(id string) {
	s.mu.Lock()
	delete(s.m, id)
	s.mu.Unlock()
}

func (s *inflightSet) has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.m[id]
	return ok
}
