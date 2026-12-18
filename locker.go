package wecom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.laravel.com/redis"
)

var (
	// ErrLockNotAcquired 表示分布式独占租约锁已被其他节点持有。
	ErrLockNotAcquired = errors.New("wecom: lock not acquired")
	// ErrLockLost 表示当前节点在运行期间失去了分布式租约锁（续期失败或超时）。
	ErrLockLost = errors.New("wecom: lock lease lost")
)

// Locker 定义分布式独占租约锁契约：保证同一时间集群中只有一个节点持有指定机器人的长连接运行权。
type Locker interface {
	// Hold 尝试获取 name 的独占租约锁并在持有期间持续续期，直到 fn 返回、ctx 取消或租约丢失。
	// 若锁正被其他节点持有，立即返回 ErrLockNotAcquired。
	Hold(ctx context.Context, name string, ttl time.Duration, fn func(ctx context.Context) error) error
}

// renewLockScript 在锁值与当前持有者 token 匹配时延长过期时间，防止误续他人租约。
var renewLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)

// releaseLockScript 在锁值与当前持有者 token 匹配时删除锁键，防止误删他人租约。
var releaseLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

// RedisLocker 基于 go.laravel.com/redis（兼容单机与 Redis Cluster）实现分布式租约锁。
type RedisLocker struct {
	client redis.Client
	prefix string
}

// NewRedisLocker 构造基于 Redis 的分布式独占租约锁；prefix 为空时默认使用 DefaultKeyPrefix + "lock:"。
func NewRedisLocker(client redis.Client, prefix ...string) *RedisLocker {
	p := DefaultKeyPrefix + "lock:"
	if len(prefix) > 0 && strings.TrimSpace(prefix[0]) != "" {
		p = strings.TrimSpace(prefix[0])
	}
	return &RedisLocker{client: client, prefix: p}
}

// Hold 使用 SET NX PX 抢占租约并按 ttl/3 周期原子续期；续期失败立即取消业务上下文并返回 ErrLockLost。
func (l *RedisLocker) Hold(ctx context.Context, name string, ttl time.Duration, fn func(ctx context.Context) error) error {
	if l == nil || l.client == nil {
		return fn(ctx)
	}
	if ttl <= 0 {
		ttl = 45 * time.Second
	}
	key := l.prefix + name
	token := uuid.NewString()

	ok, err := l.client.SetNX(ctx, key, token, ttl).Result()
	if err != nil {
		return fmt.Errorf("acquire redis lock %s: %w", name, err)
	}
	if !ok {
		return ErrLockNotAcquired
	}

	defer func() {
		relCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, relErr := releaseLockScript.Run(relCtx, l.client, []string{key}, token).Result(); relErr != nil {
			slog.Warn("release wecom redis lock failed", "lock", name, "error", relErr)
		}
	}()

	holdCtx, cancelHold := context.WithCancel(ctx)
	defer cancelHold()

	renewInterval := max(ttl/3, 500*time.Millisecond)
	ttlMS := max(ttl.Milliseconds(), 1000)

	lostCh := make(chan error, 1)
	stopRenew := make(chan struct{})
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		ticker := time.NewTicker(renewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopRenew:
				return
			case <-holdCtx.Done():
				return
			case <-ticker.C:
				rCtx, rCancel := context.WithTimeout(holdCtx, min(renewInterval, 5*time.Second))
				res, rErr := renewLockScript.Run(rCtx, l.client, []string{key}, token, ttlMS).Int64()
				rCancel()
				if rErr != nil || res != 1 {
					slog.Warn("wecom redis lock lease lost", "lock", name, "renew_result", res, "error", rErr)
					if rErr != nil {
						lostCh <- fmt.Errorf("%w: %w", ErrLockLost, rErr)
					} else {
						lostCh <- ErrLockLost
					}
					cancelHold()
					return
				}
			}
		}
	}()

	fnErr := fn(holdCtx)
	close(stopRenew)
	<-renewDone

	select {
	case lostErr := <-lostCh:
		if fnErr == nil || errors.Is(fnErr, context.Canceled) {
			return lostErr
		}
		return fnErr
	default:
		return fnErr
	}
}
