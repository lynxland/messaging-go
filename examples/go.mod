module github.com/lynxland/messaging-go/examples

go 1.25.0

// 示例只是演示用途、不会被其他模块依赖：依赖一律用占位版本 + replace 指向仓库内的本地模块，
// 克隆仓库后不需要先发布任何模块即可直接 go run。
require (
	github.com/lynxland/messaging-go v0.1.1-0.20261204012229-ac84221c8562
	github.com/lynxland/messaging-go/contrib/franz v0.0.0-00010101000000-000000000000
	github.com/lynxland/messaging-go/contrib/kafkago v0.0.0-00010101000000-000000000000
	github.com/lynxland/messaging-go/contrib/redis v0.0.0-00010101000000-000000000000
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/klauspost/compress v1.19.2 // indirect
	github.com/lynxland/messaging-go/contrib/kafkacommon v0.0.0-00010101000000-000000000000 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/redis/go-redis/v9 v9.22.0 // indirect
	github.com/segmentio/kafka-go v0.4.51 // indirect
	github.com/twmb/franz-go v1.21.7 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.13.1 // indirect
	github.com/xdg-go/pbkdf2 v1.0.0 // indirect
	github.com/xdg-go/scram v1.1.2 // indirect
	github.com/xdg-go/stringprep v1.0.4 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	golang.org/x/sys v0.30.0 // indirect
	golang.org/x/text v0.23.0 // indirect
)

replace (
	github.com/lynxland/messaging-go => ../
	github.com/lynxland/messaging-go/contrib/franz => ../contrib/franz
	github.com/lynxland/messaging-go/contrib/kafkacommon => ../contrib/kafkacommon
	github.com/lynxland/messaging-go/contrib/kafkago => ../contrib/kafkago
	github.com/lynxland/messaging-go/contrib/redis => ../contrib/redis
)
