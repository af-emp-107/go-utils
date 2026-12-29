package redis

import (
	"context"
	"fmt"
	"hash/fnv"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// Dual-write (Redis HA Phase 2): every WRITE done on the primary client is replayed,
// asynchronously and best-effort, on a secondary Redis (the new merged HA Redis).
// Reads always go to the primary only. Primary latency/behaviour is never affected:
// the replay goes via a bounded queue; if the queue is full the write is dropped (counted).

// DualWriteConfig configures the secondary. Empty => dual-write disabled (default).
type DualWriteConfig struct {
	URL       string // redis://:pass@host:port (direct, no Sentinel)
	Password  string // overrides the URL password if set
	DB        int    // target DB number on the secondary (cl1 staging DB 11/12/13 or DB 2)
	QueueSize int    // default 10000
	Workers   int    // default 4
	Timeout   time.Duration
}

// DualWriteStats are cumulative counters since process start.
type DualWriteStats struct {
	Queued  uint64 // commands accepted into the queue
	Sent    uint64 // commands successfully applied on secondary
	Failed  uint64 // secondary returned error / timeout
	Dropped uint64 // queue full => not sent
}

type dualWriter struct {
	sec                           *redis.Client
	qs                            []chan []interface{} // per-worker queue, routed by key hash => per-key order
	timeout                       time.Duration
	queued, sent, failed, dropped uint64
	closeOnce                     sync.Once
	wg                            sync.WaitGroup
	lastLog                       int64
}

func newDualWriter(c *DualWriteConfig) *dualWriter {
	if c == nil || c.URL == "" {
		return nil
	}
	o, err := redis.ParseURL(c.URL)
	if err != nil {
		log.Printf("[redis dualwrite] bad URL, disabled: %v", err)
		return nil
	}
	if c.Password != "" {
		o.Password = c.Password
	}
	o.DB = c.DB
	o.PoolSize = 10
	o.DialTimeout, o.ReadTimeout, o.WriteTimeout = time.Second, time.Second, time.Second
	o.MaxRetries = 0
	sec := redis.NewClient(o)
	qs, w, to := c.QueueSize, c.Workers, c.Timeout
	if qs <= 0 {
		qs = 10000
	}
	if w <= 0 {
		w = 4
	}
	if to <= 0 {
		to = time.Second
	}
	d := &dualWriter{sec: sec, timeout: to}
	per := qs/w + 1
	for i := 0; i < w; i++ {
		q := make(chan []interface{}, per)
		d.qs = append(d.qs, q)
		d.wg.Add(1)
		go d.run(q)
	}
	return d
}

func (d *dualWriter) run(q chan []interface{}) {
	defer d.wg.Done()
	for args := range q {
		ctx, cancel := context.WithTimeout(context.Background(), d.timeout)
		err := d.sec.Do(ctx, args...).Err()
		cancel()
		if err != nil && err != redis.Nil {
			n := atomic.AddUint64(&d.failed, 1)
			// log at most 1 line / 10s
			now := time.Now().Unix()
			if l := atomic.LoadInt64(&d.lastLog); now-l >= 10 && atomic.CompareAndSwapInt64(&d.lastLog, l, now) {
				log.Printf("[redis dualwrite] secondary write failed (total failed=%d): %v", n, err)
			}
		} else {
			atomic.AddUint64(&d.sent, 1)
		}
	}
}

// lockKey: locks are never mirrored (a lock copied to the secondary only goes stale there)
func lockKey(k interface{}) bool {
	s, ok := k.(string)
	if !ok {
		return false
	}
	return strings.HasPrefix(s, "cron:lock:") || strings.Contains(s, "_lock:")
}

func (d *dualWriter) mirror(args []interface{}) {
	if len(args) > 1 && lockKey(args[1]) {
		return
	}
	d.enqueue(args)
}

func (d *dualWriter) enqueue(args []interface{}) {
	cp := make([]interface{}, len(args))
	copy(cp, args)
	h := fnv.New32a()
	if len(cp) > 1 {
		fmt.Fprint(h, cp[1])
	}
	select {
	case d.qs[int(h.Sum32())%len(d.qs)] <- cp:
		atomic.AddUint64(&d.queued, 1)
	default:
		atomic.AddUint64(&d.dropped, 1)
	}
}

func (d *dualWriter) stats() DualWriteStats {
	if d == nil {
		return DualWriteStats{}
	}
	return DualWriteStats{atomic.LoadUint64(&d.queued), atomic.LoadUint64(&d.sent),
		atomic.LoadUint64(&d.failed), atomic.LoadUint64(&d.dropped)}
}

// close drains the queue (bounded by the secondary timeout) and closes the secondary.
func (d *dualWriter) close() {
	if d == nil {
		return
	}
	d.closeOnce.Do(func() {
		for _, q := range d.qs {
			close(q)
		}
		done := make(chan struct{})
		go func() { d.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		d.sec.Close()
	})
}

// go-redis hook: replays successful write commands (incl. pipeline / MULTI members).
func (d *dualWriter) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (d *dualWriter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && isWriteCmd(cmd.Name()) {
			d.mirror(cmd.Args())
		}
		return err
	}
}

func (d *dualWriter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		for _, c := range cmds {
			if c.Err() == nil && isWriteCmd(c.Name()) {
				d.mirror(c.Args())
			}
		}
		return err
	}
}

var writeCmds = func() map[string]struct{} {
	m := map[string]struct{}{}
	for _, n := range strings.Fields(`set setex psetex setnx mset msetnx append incr incrby decr decrby incrbyfloat getset getdel getex setrange
		del unlink expire pexpire expireat pexpireat persist rename renamenx copy restore
		hset hsetnx hmset hdel hincrby hincrbyfloat
		sadd srem spop smove sinterstore sunionstore sdiffstore
		lpush rpush lpushx rpushx lpop rpop lrem lset ltrim linsert rpoplpush lmove blpop brpop
		zadd zrem zincrby zremrangebyscore zremrangebyrank zremrangebylex zpopmin zpopmax zunionstore zinterstore
		pfadd pfmerge setbit bitop geoadd xadd xdel xtrim`) {
		m[n] = struct{}{}
	}
	return m
}()

func isWriteCmd(name string) bool {
	_, ok := writeCmds[strings.ToLower(name)]
	return ok
}
