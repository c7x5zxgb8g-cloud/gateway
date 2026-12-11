package repository

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

const (
	// defaultRedisClockSyncInterval is how often the local Redis clock offset
	// is re-calibrated via a single Redis TIME command. Between calibrations,
	// hot-path callers read local time + atomic offset with zero Redis RTTs.
	defaultRedisClockSyncInterval = 30 * time.Second

	// redisClockSyncTimeout bounds a single TIME calibration RPC so shared
	// singleflight waiters are never blocked indefinitely by a stalled socket.
	redisClockSyncTimeout = 2 * time.Second
)

// redisClockCalibrator maintains a thread-safe, atomically updated nanosecond
// offset between Redis server time and local wall clock time.
//
// Hot-path calls within syncInterval (default 30s) perform zero Redis commands
// and zero locks—only atomic loads plus time.Now().Add(offset).
type redisClockCalibrator struct {
	syncInterval       time.Duration
	offsetNanos        atomic.Int64
	lastSyncedUnixNano atomic.Int64
	sf                 singleflight.Group
	localNow           func() time.Time
}

func newRedisClockCalibrator(syncInterval time.Duration) *redisClockCalibrator {
	if syncInterval <= 0 {
		syncInterval = defaultRedisClockSyncInterval
	}
	return &redisClockCalibrator{
		syncInterval: syncInterval,
	}
}

func (c *redisClockCalibrator) interval() time.Duration {
	if c == nil || c.syncInterval <= 0 {
		return defaultRedisClockSyncInterval
	}
	return c.syncInterval
}

func (c *redisClockCalibrator) localTime() time.Time {
	if c != nil && c.localNow != nil {
		return c.localNow()
	}
	return time.Now()
}

// Offset returns the last calibrated (redisTime - localTime) offset.
func (c *redisClockCalibrator) Offset() time.Duration {
	if c == nil {
		return 0
	}
	return time.Duration(c.offsetNanos.Load())
}

// LastSyncedUnixNano returns the local UnixNano timestamp of the last
// successful calibration (0 if never calibrated).
func (c *redisClockCalibrator) LastSyncedUnixNano() int64 {
	if c == nil {
		return 0
	}
	return c.lastSyncedUnixNano.Load()
}

// Now returns the calibrated Redis server time. On the hot path (within
// syncInterval of the last calibration), it returns localTime().Add(offset)
// without issuing any Redis commands.
func (c *redisClockCalibrator) Now(ctx context.Context, rdb *redis.Client) (time.Time, error) {
	if c == nil {
		return time.Now(), nil
	}
	now := c.localTime()
	if rdb == nil {
		return now, nil
	}

	intervalNanos := c.interval().Nanoseconds()
	nowNano := now.UnixNano()
	last := c.lastSyncedUnixNano.Load()
	if last > 0 && nowNano >= last && nowNano-last < intervalNanos {
		return now.Add(time.Duration(c.offsetNanos.Load())), nil
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return time.Time{}, err
		}
	}

	val, err, _ := c.sf.Do("sync", func() (any, error) {
		innerNow := c.localTime()
		innerNano := innerNow.UnixNano()
		innerLast := c.lastSyncedUnixNano.Load()
		if innerLast > 0 && innerNano >= innerLast && innerNano-innerLast < intervalNanos {
			return innerNow.Add(time.Duration(c.offsetNanos.Load())), nil
		}

		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		syncCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), redisClockSyncTimeout)
		defer cancel()

		before := c.localTime()
		serverTime, err := rdb.Time(syncCtx).Result()
		after := c.localTime()
		if err != nil {
			// If we already have a previously calibrated offset, fall back to it
			// on transient refresh failures rather than breaking the hot path.
			if innerLast > 0 {
				return after.Add(time.Duration(c.offsetNanos.Load())), nil
			}
			return time.Time{}, fmt.Errorf("redis TIME: %w", err)
		}

		// Use the midpoint of [before, after] to halve RTT bias.
		localMid := before.Add(after.Sub(before) / 2)
		offset := serverTime.Sub(localMid)
		c.offsetNanos.Store(offset.Nanoseconds())
		c.lastSyncedUnixNano.Store(after.UnixNano())
		return after.Add(offset), nil
	})
	if err != nil {
		return time.Time{}, err
	}
	return val.(time.Time), nil
}

// redisClockRegistry shares one calibrator per *redis.Client so
// concurrency_cache.go and rpm_cache.go reuse the exact same 30s calibration
// while keeping distinct clients (e.g. unit tests) completely isolated.
var redisClockRegistry sync.Map // map[*redis.Client]*redisClockCalibrator

func redisClockForClient(rdb *redis.Client) *redisClockCalibrator {
	if rdb == nil {
		return nil
	}
	if existing, ok := redisClockRegistry.Load(rdb); ok {
		return existing.(*redisClockCalibrator)
	}
	cal := newRedisClockCalibrator(defaultRedisClockSyncInterval)
	actual, _ := redisClockRegistry.LoadOrStore(rdb, cal)
	return actual.(*redisClockCalibrator)
}

// redisNow returns the 30s-calibrated Redis server time for rdb.
// Used by concurrency_cache.go and rpm_cache.go to eliminate per-request
// Redis TIME round-trips.
func redisNow(ctx context.Context, rdb *redis.Client) (time.Time, error) {
	if rdb == nil {
		return time.Now(), nil
	}
	return redisClockForClient(rdb).Now(ctx, rdb)
}
