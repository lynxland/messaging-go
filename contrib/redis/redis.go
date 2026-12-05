// Package redis 基于 github.com/redis/go-redis/v9 实现 Redis 引擎，提供 messaging.Sender 与
// messaging.Receiver。三种模式各有独立的配置结构体与构造函数，连接配置 ConnConfig 共用：
//
//   - Streams：NewStreamSender / NewStreamReceiver。消费组消费，消息处理成功后 XACK，
//     超时未确认的消息会被重新认领，至少一次投递；
//   - Pub/Sub：NewPubSubSender / NewPubSubReceiver。PUBLISH / SUBSCRIBE 广播，没有确认语义，
//     不在线的消费者会错过消息，至多一次投递；
//   - Shard Pub/Sub：NewShardPubSubSender / NewShardPubSubReceiver。把一个目的地拆成多个 channel
//     （分片）：发布端轮询（有 Key 时按 Key 固定分片），消费端为每个分片各开一个订阅。
//
// 配置模型与 Kafka 驱动对齐：
//   - 业务代码只使用逻辑目的地名，不接触底层引擎参数；
//   - Streams / PubSub 的配置由 Conn（全局实例兜底）+ Default（全局参数兜底）+ Streams / Channels
//     （按逻辑名覆写物理名、Group、独立 Redis 实例 Conn 及调优参数）构成；
//   - Conn 与 Default 均可留空；连接参数相同的不同条目自动共享同一个底层 go-redis 客户端。
//
// 单机、Sentinel 与 Cluster 都通过 go-redis 的 UniversalClient 支持：Addrs 给一个地址是单机，
// 给多个地址是 Cluster，配合 MasterName 是 Sentinel。
package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

var (
	// ErrNoAddrs 表示既没有配置 Redis 地址，也没有通过 ConnConfig.Client 注入客户端。
	ErrNoAddrs = errors.New("messaging/redis: at least one address is required")
	// ErrGroupRequired 表示 Streams 订阅没有指定消费组。
	ErrGroupRequired = errors.New("messaging/redis: consumer group is required by streams")
	// ErrGroupNotSupported 表示 Pub/Sub 订阅指定了消费组。Pub/Sub 是广播语义，没有组内竞争消费。
	ErrGroupNotSupported = errors.New("messaging/redis: consumer group is not supported by pub/sub")
	// ErrShardsRequired 表示 Shard Pub/Sub 既没有设置 Shards，也没有登记 Channels。
	ErrShardsRequired = errors.New("messaging/redis: sharded pub/sub requires Shards or Channels")
	// ErrUnknownDestination 表示没有全局默认 Redis 连接兜底，且逻辑目的地未在配置中登记。
	ErrUnknownDestination = errors.New("messaging/redis: unknown destination")
)

const (
	// NoTrim 在 Streams 覆盖配置中用于把全局裁剪上限覆写回"不裁剪"（MaxLen / ApproxMaxLen = 0）。
	NoTrim int64 = -1

	// defaultDialTimeout 与 go-redis 的默认值一致。
	defaultDialTimeout  = 5 * time.Second
	defaultDrainTimeout = 30 * time.Second

	// 连接类错误后的重试退避范围，与 Kafka 驱动一致。
	initialBackoff = 100 * time.Millisecond
	maxBackoff     = 5 * time.Second

	// shardSeparator 是 Shards 生成的分片 channel 名里目的地与序号之间的分隔符。
	shardSeparator = "#"
)

// ConnConfig 描述一个 Redis 实例（单机、Sentinel 或 Cluster）的连接配置，全部模式共用。
type ConnConfig struct {
	// Addrs 是 Redis 地址列表：一个地址是单机，多个地址是 Cluster 种子节点，
	// 配合 MasterName 时是 Sentinel 地址。已通过 Client 注入客户端时无需设置。
	Addrs []string
	// MasterName 是 Sentinel 的主节点名。
	MasterName string
	// ClientID 是客户端名（CLIENT SETNAME）。
	ClientID string
	// Username / Password 是认证信息（ACL 用户或 requirepass）。
	Username string
	Password string
	// DB 是数据库编号，仅单机与 Sentinel 模式有效（Cluster 只有 0 号库）。
	DB int
	// TLS 是 TLS 配置；为 nil 时不启用 TLS。
	TLS *tls.Config
	// PoolSize 是每个节点的连接池大小；0 时沿用 go-redis 默认值。
	PoolSize int
	// DialTimeout 是建立连接的超时时间，0 时默认 5s。
	DialTimeout time.Duration
	// Client 注入外部已创建的 go-redis 客户端；非 nil 时忽略上述连接字段，且 Close 不会关闭它。
	Client goredis.UniversalClient
	// Logger 是本包自己的日志记录器，nil 时默认 slog.Default()。
	Logger *slog.Logger
}

// ShardConfig 配置 Shard Pub/Sub 的分片方式，发布端与订阅端必须保持一致。
type ShardConfig struct {
	// Shards 是每个目的地的默认分片数 n（生成 "<目的地>#0" … "<目的地>#n-1"）。
	Shards int
	// Channels 按逻辑目的地显式登记分片 channel 列表，优先于 Shards。
	Channels map[string][]string
}

type resolvedConn struct {
	addrs       []string
	masterName  string
	clientID    string
	username    string
	password    string
	db          int
	tls         *tls.Config
	poolSize    int
	dialTimeout time.Duration
	client      goredis.UniversalClient
	logger      *slog.Logger
}

type connKey struct {
	injected    any
	addrs       string
	masterName  string
	clientID    string
	username    string
	password    string
	db          int
	tls         *tls.Config
	poolSize    int
	dialTimeout time.Duration
}

func hasConn(c ConnConfig) bool {
	return c.Client != nil || len(c.Addrs) > 0
}

func resolveConn(c ConnConfig) (resolvedConn, error) {
	if c.Client == nil {
		if len(c.Addrs) == 0 {
			return resolvedConn{}, ErrNoAddrs
		}
		for _, a := range c.Addrs {
			if a == "" {
				return resolvedConn{}, fmt.Errorf("messaging/redis: address must not be empty")
			}
		}
		if c.DB != 0 && c.MasterName == "" && len(c.Addrs) > 1 {
			return resolvedConn{}, fmt.Errorf("messaging/redis: DB is not supported in cluster mode")
		}
	}
	if c.DialTimeout < 0 {
		return resolvedConn{}, fmt.Errorf("messaging/redis: dial timeout must not be negative, got %s", c.DialTimeout)
	}
	if c.PoolSize < 0 {
		return resolvedConn{}, fmt.Errorf("messaging/redis: pool size must not be negative, got %d", c.PoolSize)
	}
	dialTimeout := c.DialTimeout
	if dialTimeout == 0 {
		dialTimeout = defaultDialTimeout
	}
	logger := c.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With(slog.String("redis_driver", "go-redis"))

	return resolvedConn{
		addrs:       append([]string(nil), c.Addrs...),
		masterName:  c.MasterName,
		clientID:    c.ClientID,
		username:    c.Username,
		password:    c.Password,
		db:          c.DB,
		tls:         c.TLS,
		poolSize:    c.PoolSize,
		dialTimeout: dialTimeout,
		client:      c.Client,
		logger:      logger,
	}, nil
}

func (c resolvedConn) dedupKey() (connKey, bool) {
	if c.client != nil {
		t := reflect.TypeOf(c.client)
		if t == nil || !t.Comparable() {
			return connKey{}, false
		}
		return connKey{injected: c.client}, true
	}
	sorted := append([]string(nil), c.addrs...)
	slices.Sort(sorted)
	return connKey{
		addrs:       strings.Join(sorted, "\x00"),
		masterName:  c.masterName,
		clientID:    c.clientID,
		username:    c.username,
		password:    c.password,
		db:          c.db,
		tls:         c.tls,
		poolSize:    c.poolSize,
		dialTimeout: c.dialTimeout,
	}, true
}

func (c resolvedConn) connect() clientHandle {
	if c.client != nil {
		return clientHandle{client: c.client}
	}
	opts := &goredis.UniversalOptions{
		Addrs:       c.addrs,
		MasterName:  c.masterName,
		ClientName:  c.clientID,
		DB:          c.db,
		Username:    c.username,
		Password:    c.password,
		TLSConfig:   c.tls,
		DialTimeout: c.dialTimeout,
	}
	if c.poolSize > 0 {
		opts.PoolSize = c.poolSize
	}
	return clientHandle{client: goredis.NewUniversalClient(opts), owned: true}
}

// clientHandle 记录底层客户端及其归属：自己创建的在 Close 时关闭，通过 Client 注入的留给调用方。
type clientHandle struct {
	client goredis.UniversalClient
	owned  bool
}

func (h clientHandle) Close() error {
	if !h.owned {
		return nil
	}
	return h.client.Close()
}

// clientPool 在一个 Sender / Receiver 内按归一化连接参数去重共享底层客户端，并统一管理关闭。
type clientPool struct {
	byKey   map[connKey]clientHandle
	handles []clientHandle

	closeOnce sync.Once
	closeErr  error
}

func newClientPool() *clientPool {
	return &clientPool{byKey: map[connKey]clientHandle{}}
}

func (p *clientPool) acquire(conn resolvedConn) goredis.UniversalClient {
	if k, ok := conn.dedupKey(); ok {
		if h, exists := p.byKey[k]; exists {
			return h.client
		}
		h := conn.connect()
		p.byKey[k] = h
		p.handles = append(p.handles, h)
		return h.client
	}
	h := conn.connect()
	p.handles = append(p.handles, h)
	return h.client
}

// Close 关闭全部自建的底层客户端（外部注入的客户端不会关闭）。重复调用幂等。
func (p *clientPool) Close() error {
	p.closeOnce.Do(func() {
		var errs []error
		for _, h := range p.handles {
			if err := h.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		p.closeErr = errors.Join(errs...)
	})
	return p.closeErr
}

// resolvedShards 是校验并深拷贝后的分片配置。
type resolvedShards struct {
	shards   int
	channels map[string][]string
}

func resolveShards(cfg ShardConfig) (resolvedShards, error) {
	if cfg.Shards < 0 {
		return resolvedShards{}, fmt.Errorf("messaging/redis: shard count must be positive, got %d", cfg.Shards)
	}
	if cfg.Shards == 0 && len(cfg.Channels) == 0 {
		return resolvedShards{}, ErrShardsRequired
	}
	var channels map[string][]string
	if len(cfg.Channels) > 0 {
		channels = make(map[string][]string, len(cfg.Channels))
		for dest, list := range cfg.Channels {
			if dest == "" || len(list) == 0 {
				return resolvedShards{}, fmt.Errorf("messaging/redis: ShardConfig.Channels requires a non-empty destination and at least one channel")
			}
			seen := make(map[string]struct{}, len(list))
			for _, ch := range list {
				if ch == "" {
					return resolvedShards{}, fmt.Errorf("messaging/redis: ShardConfig.Channels for %q: channel name must not be empty", dest)
				}
				if _, dup := seen[ch]; dup {
					return resolvedShards{}, fmt.Errorf("messaging/redis: ShardConfig.Channels for %q: duplicate channel %q", dest, ch)
				}
				seen[ch] = struct{}{}
			}
			channels[dest] = append([]string(nil), list...)
		}
	}
	return resolvedShards{shards: cfg.Shards, channels: channels}, nil
}

// resolveChannels 返回目的地的全部分片 channel：优先使用 Channels 登记的，否则按 Shards 生成。
func (s resolvedShards) resolveChannels(destination string) ([]string, error) {
	if explicit, ok := s.channels[destination]; ok {
		return explicit, nil
	}
	if s.shards > 0 {
		channels := make([]string, s.shards)
		for i := range channels {
			channels[i] = destination + shardSeparator + strconv.Itoa(i)
		}
		return channels, nil
	}
	return nil, fmt.Errorf("messaging/redis: no shard channels for destination %q: set Shards or Channels", destination)
}

// sleepCtx 睡眠 d，ctx 先被取消时返回 false。
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
