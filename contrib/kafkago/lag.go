package kafkago

import (
	"context"
	"fmt"
	"slices"

	kafkacommon "github.com/lynxland/messaging-go/contrib/kafkacommon"

	kafka "github.com/segmentio/kafka-go"
)

// lagClient 是 Receiver.Lag 用到的 kafka-go 查询能力，*kafka.Client 实现了它。
type lagClient interface {
	Metadata(ctx context.Context, req *kafka.MetadataRequest) (*kafka.MetadataResponse, error)
	ListOffsets(ctx context.Context, req *kafka.ListOffsetsRequest) (*kafka.ListOffsetsResponse, error)
	OffsetFetch(ctx context.Context, req *kafka.OffsetFetchRequest) (*kafka.OffsetFetchResponse, error)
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
// 每次调用都新建连接、查询完即关闭，并且只使用 ConnConfig（不经过 Configure），适合按监控采集周期定时调用。
// 单个请求的超时时间与 DialTimeout 相同，整个调用受 ctx 约束。
func (r *Receiver) Lag(ctx context.Context, destination, group string) ([]PartitionLag, error) {
	cfg, physicalTopic, err := r.resolveSubscription(destination)
	if err != nil {
		return nil, err
	}
	group = cfg.resolveGroup(group)
	if group == "" {
		return nil, fmt.Errorf("%w: destination %q", ErrGroupRequired, destination)
	}
	transport := cfg.conn.newTransport()
	// 查询已经结束，连接此刻都空闲：CloseIdleConnections 会立刻关掉它们。
	defer transport.CloseIdleConnections()
	client := &kafka.Client{
		Addr:      kafka.TCP(cfg.conn.brokers...),
		Transport: transport,
		Timeout:   cfg.conn.dialTimeout,
	}
	lags, err := lag(ctx, client, physicalTopic, group)
	if err != nil {
		return nil, fmt.Errorf("messaging/kafkago: lag of %s (group %q): %w", formatTopic(physicalTopic, destination), group, err)
	}
	return lags, nil
}

// lag 依次查询 topic 的分区、各分区高水位与 group 的已提交位移，并计算滞后量。
//
// ListOffsets 与 OffsetFetch 不需要自己挑 broker：kafka-go 的 Transport 会把前者按分区 leader、
// 后者按消费组 coordinator 转发。
func lag(ctx context.Context, client lagClient, topic, group string) ([]PartitionLag, error) {
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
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

	requests := make([]kafka.OffsetRequest, len(partitions))
	indexes := make([]int, len(partitions))
	for i, p := range partitions {
		requests[i] = kafka.LastOffsetOf(int(p))
		indexes[i] = int(p)
	}
	offsets, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{
		Topics: map[string][]kafka.OffsetRequest{topic: requests},
	})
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

	fetched, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: group,
		Topics:  map[string][]int{topic: indexes},
	})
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
func partitionIDs(meta *kafka.MetadataResponse, topic string) ([]int32, error) {
	for _, t := range meta.Topics {
		if t.Name != topic {
			continue
		}
		if t.Error != nil {
			return nil, fmt.Errorf("topic metadata: %w", t.Error)
		}
		partitions := make([]int32, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			if p.Error != nil {
				return nil, fmt.Errorf("metadata of partition %d: %w", p.ID, p.Error)
			}
			partitions = append(partitions, int32(p.ID))
		}
		slices.Sort(partitions)
		return partitions, nil
	}
	return nil, fmt.Errorf("topic metadata: %w", kafka.UnknownTopicOrPartition)
}

// highWatermarks 从 ListOffsets 响应里取出 topic 各分区的最新位移，也就是高水位。
func highWatermarks(resp *kafka.ListOffsetsResponse, topic string) (map[int32]int64, error) {
	high := make(map[int32]int64, len(resp.Topics[topic]))
	for _, p := range resp.Topics[topic] {
		if p.Error != nil {
			return nil, fmt.Errorf("high watermark of partition %d: %w", p.Partition, p.Error)
		}
		if p.LastOffset < 0 {
			return nil, fmt.Errorf("high watermark of partition %d: broker returned %d", p.Partition, p.LastOffset)
		}
		high[int32(p.Partition)] = p.LastOffset
	}
	return high, nil
}

// committedOffsets 从 OffsetFetch 响应里取出各分区的已提交位移。broker 用 -1 表示从未提交，原样保留，
// 由 kafkacommon.ComputeLag 解释。
func committedOffsets(resp *kafka.OffsetFetchResponse, topic string) (map[int32]int64, error) {
	if resp.Error != nil {
		return nil, fmt.Errorf("fetch committed offsets: %w", resp.Error)
	}
	committed := make(map[int32]int64, len(resp.Topics[topic]))
	for _, p := range resp.Topics[topic] {
		if p.Error != nil {
			return nil, fmt.Errorf("committed offset of partition %d: %w", p.Partition, p.Error)
		}
		committed[int32(p.Partition)] = p.CommittedOffset
	}
	return committed, nil
}
