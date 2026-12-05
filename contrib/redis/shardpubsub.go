package redis

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/lynxland/messaging-go"
)

// ShardPubSubSenderConfig 配置 Shard Pub/Sub 生产端。
type ShardPubSubSenderConfig struct {
	Conn   ConnConfig
	Shards ShardConfig
}

// ShardPubSubReceiverConfig 配置 Shard Pub/Sub 消费端。
type ShardPubSubReceiverConfig struct {
	Conn    ConnConfig
	Shards  ShardConfig
	Default PubSubConsumerConfig
}

// ShardPubSubSender 把目的地拆成多个 channel（分片）发布消息，用来把一个目的地的流量分摊到多个
// channel（以及 Cluster 下的多个节点）上：
// 有 Key 的消息按 Key 哈希固定发往一个分片（同一 Key 走同一个 channel，顺序有保证），没有 Key 的轮询。
//
// 发布端与订阅端必须对每个目的地的分片 channel 达成一致（共享同一份 ShardConfig）。
type ShardPubSubSender struct {
	clientHandle
	shards resolvedShards
	rr     atomic.Uint64 // 没有 Key 的消息的轮询计数
}

var _ messaging.Sender = (*ShardPubSubSender)(nil)

// NewShardPubSubSender 创建 Shard Pub/Sub 模式的生产端。
func NewShardPubSubSender(cfg ShardPubSubSenderConfig) (*ShardPubSubSender, error) {
	conn, err := resolveConn(cfg.Conn)
	if err != nil {
		return nil, err
	}
	shards, err := resolveShards(cfg.Shards)
	if err != nil {
		return nil, err
	}
	return &ShardPubSubSender{clientHandle: conn.connect(), shards: shards}, nil
}

// Send 把每条消息编码后 PUBLISH 到 destination 的其中一个分片 channel。
func (s *ShardPubSubSender) Send(ctx context.Context, destination string, msgs ...*messaging.Message) error {
	channels, err := s.shards.resolveChannels(destination)
	if err != nil {
		return err
	}
	return publish(ctx, s.client, func(m *messaging.Message) (string, error) {
		return pickChannel(channels, m.Key, &s.rr), nil
	}, msgs)
}

// ShardPubSubReceiver 为目的地的每个分片 channel 各开一个订阅，接收全部分片上的消息。
type ShardPubSubReceiver struct {
	clientHandle
	shards       resolvedShards
	drainTimeout time.Duration
}

var _ messaging.Receiver = (*ShardPubSubReceiver)(nil)

// NewShardPubSubReceiver 创建 Shard Pub/Sub 模式的消费端。
func NewShardPubSubReceiver(cfg ShardPubSubReceiverConfig) (*ShardPubSubReceiver, error) {
	conn, err := resolveConn(cfg.Conn)
	if err != nil {
		return nil, err
	}
	shards, err := resolveShards(cfg.Shards)
	if err != nil {
		return nil, err
	}
	def, err := resolvePubSubConsumerDefault(cfg.Default)
	if err != nil {
		return nil, err
	}
	return &ShardPubSubReceiver{
		clientHandle: conn.connect(),
		shards:       shards,
		drainTimeout: def.drainTimeout,
	}, nil
}

// Receive 实现 messaging.Receiver：订阅 destination 的全部分片 channel 并持续投递消息，直到 ctx 被取消。
// 投递语义与 Pub/Sub 相同（至多一次、没有消费组），见 PubSubReceiver.Receive。
func (r *ShardPubSubReceiver) Receive(ctx context.Context, sub messaging.Subscription, handler messaging.HandlerFunc) error {
	if err := rejectGroup(sub); err != nil {
		return err
	}
	channels, err := r.shards.resolveChannels(sub.Destination)
	if err != nil {
		return err
	}
	return consumeChannels(ctx, r.client, r.drainTimeout, sub, handler, channels)
}

// pickChannel 为消息挑选分片 channel：有 Key 时按 Key 哈希固定分片，否则轮询。
func pickChannel(channels []string, key string, rr *atomic.Uint64) string {
	if key != "" {
		return channels[fnv32a(key)%uint32(len(channels))]
	}
	return channels[int((rr.Add(1)-1)%uint64(len(channels)))]
}
