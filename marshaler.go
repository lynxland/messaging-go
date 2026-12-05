package messaging

import (
	"encoding/json"
	"fmt"
)

// ContentTypeJSON 是 JSON 消息体的媒体类型。
const ContentTypeJSON = "application/json"

// ContentTypeOctetStream 是原始字节的媒体类型。
const ContentTypeOctetStream = "application/octet-stream"

// Marshaler 负责业务对象与消息字节流之间的编解码。
//
// Producer.MarshalAndSend 用 Marshal 编码出站消息并写入 content-type；
// 泛型订阅（SubscribeTyped）用 Unmarshal 解码入站消息。
type Marshaler interface {
	// ContentType 返回该 Marshaler 产生的媒体类型。
	ContentType() string
	// Marshal 把业务对象编码为消息体。
	Marshal(v any) ([]byte, error)
	// Unmarshal 把消息体解码到 dst（必须是指针）。
	Unmarshal(data []byte, dst any) error
}

// JSONMarshaler 使用 encoding/json 编解码，是 Producer 与 Consumer 的默认实现。
type JSONMarshaler struct{}

// ContentType 返回 application/json。
func (JSONMarshaler) ContentType() string { return ContentTypeJSON }

// Marshal 使用 encoding/json 编码。
func (JSONMarshaler) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// Unmarshal 使用 encoding/json 解码。
func (JSONMarshaler) Unmarshal(data []byte, dst any) error {
	return json.Unmarshal(data, dst)
}

// RawMarshaler 原样传递字节，不做任何编码。
//
// Marshal 接受 []byte 与 string；Unmarshal 支持 *[]byte 与 *string。
type RawMarshaler struct{}

// ContentType 返回 application/octet-stream。
func (RawMarshaler) ContentType() string { return ContentTypeOctetStream }

// Marshal 对 []byte 原样返回，对 string 转为字节，其他类型报错。
func (RawMarshaler) Marshal(v any) ([]byte, error) {
	switch p := v.(type) {
	case []byte:
		return p, nil
	case string:
		return []byte(p), nil
	default:
		return nil, fmt.Errorf("messaging: raw marshaler cannot marshal %T", v)
	}
}

// Unmarshal 把消息体拷贝到 *[]byte 或 *string。
func (RawMarshaler) Unmarshal(data []byte, dst any) error {
	switch p := dst.(type) {
	case *[]byte:
		*p = append((*p)[:0], data...)
		return nil
	case *string:
		*p = string(data)
		return nil
	default:
		return fmt.Errorf("messaging: raw marshaler cannot unmarshal into %T", dst)
	}
}

// marshal 由 Producer 调用，统一错误包装。
func marshal(c Marshaler, v any) ([]byte, error) {
	data, err := c.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("messaging: marshal payload: %w", err)
	}
	return data, nil
}

// unmarshal 由泛型订阅调用，统一错误包装。
func unmarshal(c Marshaler, data []byte, dst any) error {
	if err := c.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("messaging: unmarshal payload: %w", err)
	}
	return nil
}

var (
	_ Marshaler = JSONMarshaler{}
	_ Marshaler = RawMarshaler{}
)
