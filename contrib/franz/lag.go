package franz

import (
	"context"
	"fmt"
	"slices"

	"github.com/twmb/franz-go/pkg/kerr"
	kgo "github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	kafkacommon "github.com/lynxland/messaging-go/contrib/kafkacommon"
)

// listOffsetsLatest 是 ListOffsets 请求里表示"最新位移"的时间戳，返回分区里下一条将被写入的位置。
const listOffsetsLatest = -1

// maxOffsetFetchVersion 是查询已提交位移时允许的 OffsetFetch 协议最高版本。
//
// franz-go 发原始请求时总是用 broker 支持的最高版本，而 OffsetFetch 从 v8（KIP-848）起把单个消费组
// 改成了 Groups 列表，v10 起又用 topic ID 代替 topic 名。这里查的是经典消费组的位移，钉在 v7 及以下：
// 请求形状与 broker 版本无关，也不依赖 franz-go 对 topic ID 的解析。
const maxOffsetFetchVersion = 7

// lagVersions 返回查询滞后量所用的协议版本上限：取 franz-go 的稳定版本集，只把 OffsetFetch 压到 v7。
func lagVersions() *kversion.Versions {
	versions := kversion.Stable()
	versions.SetMaxKeyVersion(int16(kmsg.OffsetFetch), maxOffsetFetchVersion)
	return versions
}

// lagClientOpts 构造查询滞后量的临时客户端选项：只带连接配置，不带消费端的 ClientOptions。
func (c resolvedConn) lagClientOpts() []kgo.Opt {
	return append(c.commonOpts(nil), kgo.MaxVersions(lagVersions()))
}

// Lag 返回 group 在 destination 各分区上的消费滞后量，按分区号升序排列，topic 的每个分区各占一项。
// 滞后量等于高水位（分区里下一条将被写入的位移）减去消费组已提交的位移（下一条待消费的位置）。
//
// group 为空时沿用配置里的消费组，优先级与 Receive 一致（Topics[destination].Group > group > Default.Group），
// 仍然为空则返回 ErrGroupRequired。destination 未登记且没有全局集群兜底时返回 ErrUnknownTopic；
// topic 在集群里不存在或查询失败时返回错误。
//
// 从未提交过位移的分区（包括消费组不存在的情况）不报错：它的 Committed 与 Lag 均为 NoCommittedOffset，
// 调用方不应把它当成满额积压。已提交位移超过高水位时（例如 topic 被删除重建）Lag 记为 0。
//
// 每次调用都新建客户端与连接、查询完即关闭，并且只使用 ConnConfig（不经过 ClientOptions），
// 适合按监控采集周期定时调用。整个调用受 ctx 约束，单个请求另受 franz-go 默认的请求超时（30s）限制。
func (r *Receiver) Lag(ctx context.Context, destination, group string) ([]PartitionLag, error) {
	cfg, physicalTopic, err := r.resolveSubscription(destination)
	if err != nil {
		return nil, err
	}
	group = cfg.resolveGroup(group)
	if group == "" {
		return nil, fmt.Errorf("%w: destination %q", ErrGroupRequired, destination)
	}
	client, err := kgo.NewClient(cfg.conn.lagClientOpts()...)
	if err != nil {
		return nil, fmt.Errorf("messaging/franz: create lag client: %w", err)
	}
	defer client.Close()
	lags, err := lag(ctx, client, physicalTopic, group)
	if err != nil {
		return nil, fmt.Errorf("messaging/franz: lag of %s (group %q): %w", formatTopic(physicalTopic, destination), group, err)
	}
	return lags, nil
}

// lag 依次查询 topic 的分区、各分区高水位与 group 的已提交位移，并计算滞后量。
//
// ListOffsets 与 OffsetFetch 不需要自己挑 broker：franz-go 把它们视为分片请求，前者按分区 leader、
// 后者按消费组 coordinator 拆开发送，再把响应合并成一个。
func lag(ctx context.Context, client kmsg.Requestor, topic, group string) ([]PartitionLag, error) {
	metaReq := kmsg.NewPtrMetadataRequest()
	metaReq.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	meta, err := metaReq.RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("fetch metadata: %w", err)
	}
	partitions, err := partitionIDs(meta, topic)
	if err != nil {
		return nil, err
	}
	if len(partitions) == 0 {
		return []PartitionLag{}, nil
	}

	offsetReq := kmsg.NewPtrListOffsetsRequest()
	offsetTopic := kmsg.NewListOffsetsRequestTopic()
	offsetTopic.Topic = topic
	for _, p := range partitions {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition = p
		part.Timestamp = listOffsetsLatest
		offsetTopic.Partitions = append(offsetTopic.Partitions, part)
	}
	offsetReq.Topics = []kmsg.ListOffsetsRequestTopic{offsetTopic}
	offsets, err := offsetReq.RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("fetch high watermarks: %w", err)
	}
	high, err := highWatermarks(offsets, topic)
	if err != nil {
		return nil, err
	}
	// broker 漏答分区时不能把残缺的结果当成"没有分区"。
	if len(high) != len(partitions) {
		return nil, fmt.Errorf("high watermarks of %d partitions requested, %d returned", len(partitions), len(high))
	}

	fetchReq := kmsg.NewPtrOffsetFetchRequest()
	fetchReq.Group = group
	fetchReq.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: partitions}}
	fetched, err := fetchReq.RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("fetch committed offsets: %w", err)
	}
	committed, err := committedOffsets(fetched, topic)
	if err != nil {
		return nil, err
	}
	return kafkacommon.ComputeLag(high, committed), nil
}

// partitionIDs 从元数据响应里取出 topic 的分区号，按升序返回；topic 不存在或有分区出错时报错。
func partitionIDs(meta *kmsg.MetadataResponse, topic string) ([]int32, error) {
	for _, t := range meta.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
			return nil, fmt.Errorf("topic metadata: %w", err)
		}
		partitions := make([]int32, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				return nil, fmt.Errorf("metadata of partition %d: %w", p.Partition, err)
			}
			partitions = append(partitions, p.Partition)
		}
		slices.Sort(partitions)
		return partitions, nil
	}
	return nil, fmt.Errorf("topic metadata: %w", kerr.UnknownTopicOrPartition)
}

// highWatermarks 从 ListOffsets 响应里取出 topic 各分区的最新位移，也就是高水位。
func highWatermarks(resp *kmsg.ListOffsetsResponse, topic string) (map[int32]int64, error) {
	high := make(map[int32]int64)
	for _, t := range resp.Topics {
		if t.Topic != topic {
			continue
		}
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				return nil, fmt.Errorf("high watermark of partition %d: %w", p.Partition, err)
			}
			if p.Offset < 0 {
				return nil, fmt.Errorf("high watermark of partition %d: broker returned %d", p.Partition, p.Offset)
			}
			high[p.Partition] = p.Offset
		}
	}
	return high, nil
}

// committedOffsets 从 OffsetFetch 响应里取出各分区的已提交位移。broker 用 -1 表示从未提交，原样保留，
// 由 kafkacommon.ComputeLag 解释。
//
// OffsetFetch 响应有新旧两种形状（v8 起的 Groups、v0-v7 的顶层 Topics）。franz-go 处理完单个消费组的
// 响应后总会把结果回填到顶层 Topics，所以只认它即可。
func committedOffsets(resp *kmsg.OffsetFetchResponse, topic string) (map[int32]int64, error) {
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return nil, fmt.Errorf("fetch committed offsets: %w", err)
	}
	committed := make(map[int32]int64)
	for _, t := range resp.Topics {
		if t.Topic != topic {
			continue
		}
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				return nil, fmt.Errorf("committed offset of partition %d: %w", p.Partition, err)
			}
			committed[p.Partition] = p.Offset
		}
	}
	return committed, nil
}
