package redis

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/lynxland/messaging-go"
)

// 消费端填充在 messaging.Message.Metadata 中的键。
const (
	// MetaStream 是 Streams 实际消费的物理 stream 名（string）。当逻辑名与物理名分离时，
	// msg.Destination 为逻辑名，真实物理 stream 名通过 MetaStream 读取。
	MetaStream = "redis.stream"
	// MetaStreamID 是 Streams 条目的 ID（string），例如 "1700000000000-5"。
	MetaStreamID = "redis.stream-id"
	// MetaChannel 是 Pub/Sub 实际收到消息的物理 channel（string）。
	// Destination 始终是逻辑目的地，这里是实际收到的物理或分片 channel。
	MetaChannel = "redis.channel"
)

// Stream 返回消息实际来自的物理 stream 名。仅 Streams 模式有值。
func Stream(msg *messaging.Message) (string, bool) {
	return metaValue[string](msg, MetaStream)
}

// StreamID 返回消息在 stream 中的条目 ID。仅 Streams 模式有值。
func StreamID(msg *messaging.Message) (string, bool) {
	return metaValue[string](msg, MetaStreamID)
}

// Channel 返回实际收到消息的物理 channel。仅 Pub/Sub 模式有值。
func Channel(msg *messaging.Message) (string, bool) {
	return metaValue[string](msg, MetaChannel)
}

// Timestamp 返回消息写入 stream 的时间（由条目 ID 的毫秒部分解析）。仅 Streams 模式有值。
func Timestamp(msg *messaging.Message) (time.Time, bool) {
	id, ok := StreamID(msg)
	if !ok {
		return time.Time{}, false
	}
	ms, _, _ := strings.Cut(id, "-")
	n, err := strconv.ParseInt(ms, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(n).UTC(), true
}

func metaValue[T any](msg *messaging.Message, key string) (T, bool) {
	var zero T
	if msg == nil || msg.Metadata == nil {
		return zero, false
	}
	v, ok := msg.Metadata[key].(T)
	return v, ok
}

// Streams 条目的字段名。payload 与 key 是保留字段，消息头带 "h:" 前缀存放，用 XRANGE 可以直接查看。
const (
	fieldPayload      = "payload"
	fieldKey          = "key"
	fieldHeaderPrefix = "h:"
)

// encodeStreamEntry 把消息编码为 XADD 的字段。
func encodeStreamEntry(m *messaging.Message) map[string]interface{} {
	values := make(map[string]interface{}, 2+len(m.Headers))
	values[fieldPayload] = m.Payload
	if m.Key != "" {
		values[fieldKey] = m.Key
	}
	for k, v := range m.Headers {
		values[fieldHeaderPrefix+k] = v
	}
	return values
}

// decodeStreamEntry 把 XREADGROUP / XAUTOCLAIM 返回的条目解码为消息。无法识别的字段被忽略。
func decodeStreamEntry(logicalDestination, physicalStream string, xm goredis.XMessage) *messaging.Message {
	msg := &messaging.Message{
		Destination: logicalDestination,
		Metadata: map[string]any{
			MetaStream:   physicalStream,
			MetaStreamID: xm.ID,
		},
	}
	for field, value := range xm.Values {
		s, _ := value.(string)
		switch {
		case field == fieldPayload:
			msg.Payload = []byte(s)
		case field == fieldKey:
			msg.Key = s
		case strings.HasPrefix(field, fieldHeaderPrefix):
			if msg.Headers == nil {
				msg.Headers = messaging.Headers{}
			}
			msg.Headers[strings.TrimPrefix(field, fieldHeaderPrefix)] = s
		}
	}
	return msg
}

// Pub/Sub 的 PUBLISH 只接收一个字符串参数，所以 Key、Headers 与消息体要打包成一个信封：
//
//	"MG1" | 版本(1 字节) | Key 长度(u16) | Key | 消息头数量(u16) | [名称长度(u16) | 名称 | 值长度(u32) | 值]* | 消息体
//
// 消息体放在末尾、不带长度，剩余的字节都是它。没有魔数的载荷不是本库编码的（例如 redis-cli 直接
// PUBLISH 的内容），整段按原始消息体透传。
const (
	envelopeVersion byte = 1

	maxUint16 = math.MaxUint16
)

var envelopeMagic = []byte("MG1")

// encodePubSub 编码 Pub/Sub 信封。
func encodePubSub(m *messaging.Message) ([]byte, error) {
	if len(m.Key) > maxUint16 {
		return nil, fmt.Errorf("messaging/redis: message key is too long (%d bytes, max %d)", len(m.Key), maxUint16)
	}
	buf := make([]byte, 0, len(envelopeMagic)+11+len(m.Key)+len(m.Payload))
	buf = append(buf, envelopeMagic...)
	buf = append(buf, envelopeVersion)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(m.Key)))
	buf = append(buf, m.Key...)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(m.Headers)))
	for k, v := range m.Headers {
		if len(k) > maxUint16 {
			return nil, fmt.Errorf("messaging/redis: header name %q is too long (%d bytes, max %d)", k, len(k), maxUint16)
		}
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(k)))
		buf = append(buf, k...)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(v)))
		buf = append(buf, v...)
	}
	return append(buf, m.Payload...), nil
}

// decodePubSub 解码 Pub/Sub 信封，返回 Key、消息头与消息体。没有魔数或内容损坏时整段按原始消息体透传。
func decodePubSub(payload []byte) (key string, headers messaging.Headers, body []byte) {
	if !bytes.HasPrefix(payload, envelopeMagic) {
		return "", nil, payload
	}
	p := payload[len(envelopeMagic):]
	if len(p) < 1 || p[0] != envelopeVersion {
		return "", nil, payload
	}
	p = p[1:]

	take := func(n int) ([]byte, bool) {
		if len(p) < n {
			return nil, false
		}
		b := p[:n]
		p = p[n:]
		return b, true
	}
	keyLen, ok := take(2)
	if !ok {
		return "", nil, payload
	}
	kb, ok := take(int(binary.BigEndian.Uint16(keyLen)))
	if !ok {
		return "", nil, payload
	}
	key = string(kb)

	count, ok := take(2)
	if !ok {
		return "", nil, payload
	}
	for range int(binary.BigEndian.Uint16(count)) {
		nameLen, ok := take(2)
		if !ok {
			return "", nil, payload
		}
		name, ok := take(int(binary.BigEndian.Uint16(nameLen)))
		if !ok {
			return "", nil, payload
		}
		valLen, ok := take(4)
		if !ok {
			return "", nil, payload
		}
		val, ok := take(int(binary.BigEndian.Uint32(valLen)))
		if !ok {
			return "", nil, payload
		}
		if headers == nil {
			headers = messaging.Headers{}
		}
		headers[string(name)] = string(val)
	}
	return key, headers, p
}
