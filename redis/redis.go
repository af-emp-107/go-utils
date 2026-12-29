package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/mediocregopher/radix/v3"
	"github.com/redis/go-redis/v9"
)

var ctx = context.Background()

// ClientOptions struct contains the options for connecting to redis
type ClientOptions struct {
	Host            string
	Port            string
	Password        string
	MaxRetries      int
	MinRetryBackOff time.Duration
	MaxRetryBackOff time.Duration
	WriteTimeout    time.Duration
	DB              int
	PoolSize        int

	// Dual write (single-Redis Phase 2). nil = off. Writes are replayed async on the secondary; reads stay on primary.
	DualWrite *DualWriteConfig

	// Sentinel mode (Redis HA). Empty SentinelAddrs = direct mode (Host:Port), same as before.
	// In sentinel mode Host/Port are ignored; Password/DB apply to the master.
	SentinelAddrs    []string // "h1:26379","h2:26379",...
	SentinelMaster   string   // default "mymaster"
	SentinelPassword string   // optional, only for sentinel processes
}

var dummyHashMap = make(map[string]string)

// Client struct holds connection to redis
type Client struct {
	conn *redis.Client
	dw   *dualWriter
}

// Clientv2 struct holds pool connection to redis using radix dep
type Clientv2 struct {
	pool radix.Client // *radix.Pool (direct) or *radix.Sentinel (HA); nil if connect failed
	dw   *dualWriter
}

// NewClient method will return a pointer to new client object
func NewClient(opts *ClientOptions) *Client {
	var poolSize = 20
	if opts.PoolSize > 0 {
		poolSize = opts.PoolSize
	}
	var redisClient *redis.Client
	if len(opts.SentinelAddrs) > 0 {
		// go-redis FailoverClient: asks Sentinel for the master, re-resolves on connection error and on
		// READONLY (old master demoted), and subscribes to +switch-master.
		redisClient = redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       sentinelMaster(opts),
			SentinelAddrs:    opts.SentinelAddrs,
			SentinelPassword: opts.SentinelPassword,
			Password:         opts.Password,
			DB:               opts.DB,
			MaxRetries:       opts.MaxRetries,
			MinRetryBackoff:  opts.MinRetryBackOff,
			MaxRetryBackoff:  opts.MaxRetryBackOff,
			WriteTimeout:     opts.WriteTimeout,
			PoolSize:         poolSize,
		})
	} else {
		redisClient = redis.NewClient(&redis.Options{
			Addr:            opts.Host + ":" + opts.Port,
			Password:        opts.Password,
			DB:              opts.DB,
			MaxRetries:      opts.MaxRetries,
			MinRetryBackoff: opts.MinRetryBackOff,
			MaxRetryBackoff: opts.MaxRetryBackOff,
			WriteTimeout:    opts.WriteTimeout,
			PoolSize:        poolSize,
		})
	}
	var client = &Client{conn: redisClient}
	if dw := newDualWriter(opts.DualWrite); dw != nil {
		client.dw = dw
		redisClient.AddHook(dw) // covers every client method AND raw GetConn() usage
	}
	return client
}

// NewV2Client will return the pool connection to radix object
func NewV2Client(opts *ClientOptions) *Clientv2 {
	// Ref: https://github.com/mediocregopher/radix/blob/master/radix.go#L107
	customConnFunc := func(network, addr string) (radix.Conn, error) {
		return radix.Dial(network, addr,
			radix.DialTimeout(opts.WriteTimeout),
			radix.DialAuthPass(opts.Password),
			radix.DialSelectDB(opts.DB),
		)
	}
	poolSize := opts.PoolSize
	if poolSize == 0 {
		poolSize = 15
	}

	if len(opts.SentinelAddrs) > 0 {
		sc, err := radix.NewSentinel(sentinelMaster(opts), opts.SentinelAddrs,
			radix.SentinelPoolFunc(func(network, addr string) (radix.Client, error) {
				return radix.NewPool(network, addr, poolSize, radix.PoolConnFunc(customConnFunc))
			}),
			radix.SentinelConnFunc(func(network, addr string) (radix.Conn, error) {
				dopts := []radix.DialOpt{radix.DialTimeout(opts.WriteTimeout)}
				if opts.SentinelPassword != "" {
					dopts = append(dopts, radix.DialAuthPass(opts.SentinelPassword))
				}
				return radix.Dial(network, addr, dopts...)
			}))
		if err != nil {
			// same as direct failure: nil pool => all methods become no-ops
			return &Clientv2{dw: newDualWriter(opts.DualWrite)}
		}
		return &Clientv2{pool: sc, dw: newDualWriter(opts.DualWrite)}
	}
	rclient, err := radix.NewPool("tcp", opts.Host+":"+opts.Port, poolSize, radix.PoolConnFunc(customConnFunc))
	if err != nil {
		return &Clientv2{dw: newDualWriter(opts.DualWrite)}
	}
	var client = &Clientv2{pool: rclient, dw: newDualWriter(opts.DualWrite)}
	return client
}

func sentinelMaster(opts *ClientOptions) string {
	if opts.SentinelMaster != "" {
		return opts.SentinelMaster
	}
	return "mymaster"
}

// GetConn returns a pointer to the underlying redis library
func (c *Client) GetConn() *redis.Client {
	return c.conn
}

// HIncrBy will increment a hash map key
func (c *Client) HIncrBy(key, field string, inc int64) int64 {
	resp := c.conn.HIncrBy(ctx, key, field, inc)
	result, _ := resp.Result()
	return result
}

func (c *Client) SIsMember(key, member string) bool {
	resp := c.conn.SIsMember(ctx, key, member)
	result, _ := resp.Result()
	return result
}

func (c *Client) SAdd(key, member string) int64 {
	resp := c.conn.SAdd(ctx, key, member)
	result, _ := resp.Result()
	return result
}

func (c *Client) SRandMember(key string) string {
	resp := c.conn.SRandMember(ctx, key)
	result, _ := resp.Result()
	return result
}

func (c *Client) SCard(key string) int64 {
	resp := c.conn.SCard(ctx, key)
	result, _ := resp.Result()
	return result
}

func (c *Client) SRem(key, member string) int64 {
	resp := c.conn.SRem(ctx, key, member)
	result, _ := resp.Result()
	return result
}

// HGetAll will return the hash map
func (c *Client) HGetAll(key string) map[string]string {
	resp := c.conn.HGetAll(ctx, key)
	result, err := resp.Result()
	if err != nil {
		return dummyHashMap
	}
	return result
}

// HGet will return the hash map key
func (c *Client) HGet(key, field string) (string, bool) {
	resp := c.conn.HGet(ctx, key, field)
	result, err := resp.Result()
	if err != nil {
		return "", false
	}
	return result, true
}

// Del method will remove single key from redis
func (c *Client) Del(key string) {
	c.conn.Del(ctx, key)
}

// DelMulti method will remove multiple keys from redis
func (c *Client) DelMulti(keys []string) {
	c.conn.Del(ctx, keys...)
}

// HIncrBy will increment a hash map key
func (c *Clientv2) HIncrBy(key, field string, inc int64) {
	if c.pool != nil {
		val := strconv.Itoa(int(inc))
		c.pool.Do(radix.Cmd(nil, "HINCRBY", key, field, val))
		c.dualWrite("HINCRBY", key, field, val)
	}
}

// HIncrByFloat will increment a hash map key
func (c *Clientv2) HIncrByFloat(key, field string, inc float64) {
	if c.pool != nil {
		val := fmt.Sprintf("%f", inc)
		c.pool.Do(radix.Cmd(nil, "HINCRBYFLOAT", key, field, val))
		c.dualWrite("HINCRBYFLOAT", key, field, val)
	}
}

// HGet will get the value of hashmap field
func (c *Clientv2) HGet(key, field string) string {
	var result string
	if c.pool != nil {
		c.pool.Do(radix.Cmd(&result, "HGET", key, field))
	}
	return result
}

// SCard will get the size of set
func (c *Clientv2) SCard(key string) int {
	var count int
	if c.pool != nil {
		c.pool.Do(radix.Cmd(&count, "SCARD", key))
	}
	return count
}

func (c *Clientv2) SRem(key, member string) int {
	var count int
	if c.pool != nil {
		c.pool.Do(radix.Cmd(&count, "SREM", key, member))
		c.dualWrite("SREM", key, member)
	}
	return count
}

// SIsMember will will check if value is in the set
func (c *Clientv2) SIsMember(key, val string) int {
	var isMember int
	if c.pool != nil {
		c.pool.Do(radix.Cmd(&isMember, "SISMEMBER", key, val))
	}
	return isMember
}

// SAdd will add the member to the set
func (c *Clientv2) SAdd(key, field string) int {
	var success int
	if c.pool != nil {
		c.pool.Do(radix.Cmd(&success, "SADD", key, field))
		c.dualWrite("SADD", key, field)
	}
	return success
}

func (c *Clientv2) SRandMember(key string) string {
	var result string
	if c.pool != nil {
		c.pool.Do(radix.Cmd(&result, "SRANDMEMBER", key))
	}
	return result
}

// Close method closes the redis connection
func (c *Client) Close() {
	c.dw.close()
	if c.conn != nil {
		c.conn.Close()
	}
}

// Close method closes the redis connection
func (c *Clientv2) Close() {
	c.dw.close()
	if c.pool != nil {
		c.pool.Close()
	}
}

// DualWriteStats returns dual-write counters (zero if disabled).
func (c *Client) DualWriteStats() DualWriteStats { return c.dw.stats() }

// DualWriteStats returns dual-write counters (zero if disabled).
func (c *Clientv2) DualWriteStats() DualWriteStats { return c.dw.stats() }

func (c *Clientv2) dualWrite(args ...interface{}) {
	if c.dw != nil {
		c.dw.mirror(args)
	}
}
