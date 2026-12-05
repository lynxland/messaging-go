// Package protobuf 提供基于 google.golang.org/protobuf 的 Marshaler。
//
// 它是独立于核心包的扩展模块，通过 messaging.WithMarshaler 接入 Producer 与 Consumer：
//
//	messaging.WithMarshaler(protobuf.Marshaler{
//		MarshalOptions:   proto.MarshalOptions{Deterministic: true},
//		UnmarshalOptions: proto.UnmarshalOptions{DiscardUnknown: true},
//	})
package protobuf

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/lynxland/messaging-go"
)

// ContentType 是 Protobuf 消息体的媒体类型，由 Producer 写入 content-type 消息头。
const ContentType = "application/protobuf"

// Marshaler 使用 google.golang.org/protobuf 编解码消息体，零值即可使用。
//
// 编解码选项直接使用 protobuf 自己的定义（proto.MarshalOptions / proto.UnmarshalOptions），
// 不另造一套。Marshal 只接受 proto.Message，也就是生成代码里的 *T 指针；
// Unmarshal 的 dst 必须是指向 proto.Message 的指针，SubscribeTyped[T] 传入的 *T 满足这一要求。
type Marshaler struct {
	proto.MarshalOptions
	proto.UnmarshalOptions
}

// ContentType 返回 application/protobuf。
func (Marshaler) ContentType() string { return ContentType }

// Marshal 编码 proto.Message，其他类型报错。
func (m Marshaler) Marshal(v any) ([]byte, error) {
	msg, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("messaging/protobuf: cannot marshal %T: not a proto.Message", v)
	}
	return m.MarshalOptions.Marshal(msg)
}

// Unmarshal 把消息体解码到 dst，dst 必须是指向 proto.Message 的指针。
func (m Marshaler) Unmarshal(data []byte, dst any) error {
	msg, ok := dst.(proto.Message)
	if !ok {
		return fmt.Errorf("messaging/protobuf: cannot unmarshal into %T: not a proto.Message", dst)
	}
	return m.UnmarshalOptions.Unmarshal(data, msg)
}

var _ messaging.Marshaler = Marshaler{}
