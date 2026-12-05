package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"
)

// Recover 把 handler 中的 panic 转换为 error，使其走统一的 ErrorHandler 流程，
// 避免单个 panic 导致整个进程崩溃。
func Recover() ConsumeMiddleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, msg *Message) (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("messaging: panic in message handler: %v\n%s", r, debug.Stack())
				}
			}()
			return next(ctx, msg)
		}
	}
}

// Retry 在 handler 失败时进行有限次重试，适合处理数据库抖动、下游超时等瞬时错误。
//
// maxAttempts 是总尝试次数（含首次），小于 1 视为 1；delay 是每次重试前的固定等待，
// 小于等于 0 表示不等待。等待期间 ctx 被取消会中止重试并返回错误。
// 消息处理不具备幂等性时请谨慎使用：重试意味着 handler 可能被多次执行。
func Retry(maxAttempts int, delay time.Duration) ConsumeMiddleware {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, msg *Message) error {
			var err error
			for attempt := 1; ; attempt++ {
				err = next(ctx, msg)
				if err == nil || attempt >= maxAttempts {
					return err
				}
				if sleepErr := sleep(ctx, delay); sleepErr != nil {
					return errors.Join(err, sleepErr)
				}
			}
		}
	}
}

// Logging 记录每条消息的处理过程：开始与成功在 Debug 级别，失败在 Error 级别。
func Logging(logger ...*slog.Logger) ConsumeMiddleware {
	log := loggerOrDefault(logger)
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, msg *Message) error {
			if !log.Enabled(ctx, slog.LevelDebug) {
				return next(ctx, msg)
			}
			attrs := []any{
				slog.String("destination", msg.Destination),
				slog.String("key", msg.Key),
				slog.String("id", msg.Header(HeaderID)),
			}
			start := time.Now()
			log.DebugContext(ctx, "handling message", attrs...)
			err := next(ctx, msg)
			if err != nil {
				log.ErrorContext(ctx, "message handler failed", append(attrs,
					slog.Any("error", err), slog.Duration("elapsed", time.Since(start)))...)
			} else {
				log.DebugContext(ctx, "message handled", append(attrs,
					slog.Duration("elapsed", time.Since(start)))...)
			}
			return err
		}
	}
}

// sleep 等待 d；d 非正时立即返回，ctx 取消时返回 ctx.Err()。
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// loggerOrDefault 返回首个非 nil 的 logger，否则返回 slog.Default()。
func loggerOrDefault(loggers []*slog.Logger) *slog.Logger {
	for _, l := range loggers {
		if l != nil {
			return l
		}
	}
	return slog.Default()
}
