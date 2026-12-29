package redis

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func waitStats(c *Client, f func(DualWriteStats) bool) DualWriteStats {
	for i := 0; i < 100; i++ {
		if s := c.DualWriteStats(); f(s) {
			return s
		}
		time.Sleep(50 * time.Millisecond)
	}
	return c.DualWriteStats()
}

func rawGet(port int, db int, cmd ...interface{}) (interface{}, error) {
	r := redis.NewClient(&redis.Options{Addr: fmt.Sprintf("127.0.0.1:%d", port), DB: db})
	defer r.Close()
	return r.Do(ctx, cmd...).Result()
}

func newDW(pp, sp int, extra *DualWriteConfig) *Client {
	dw := &DualWriteConfig{URL: fmt.Sprintf("redis://127.0.0.1:%d", sp), DB: 2}
	if extra != nil {
		dw.QueueSize = extra.QueueSize
		dw.Workers = extra.Workers
	}
	return NewClient(&ClientOptions{Host: "127.0.0.1", Port: fmt.Sprint(pp), DB: 1, DualWrite: dw})
}

func TestDualWriteAllWriteMethodsAndRawConn(t *testing.T) {
	pp, sp := startRedis(t), startRedis(t)
	c := newDW(pp, sp, nil)
	c.HIncrBy("h", "f", 5)
	c.SAdd("s", "m1")
	c.SAdd("s", "m2")
	c.SRem("s", "m2")
	c.GetConn().HIncrByFloat(ctx, "h", "g", 1.5) // raw conn
	c.GetConn().Set(ctx, "k", "v", time.Hour)    // raw conn + TTL
	c.GetConn().Pipelined(ctx, func(p redis.Pipeliner) error { p.HIncrBy(ctx, "h", "f", 1); p.Get(ctx, "k"); return nil })
	c.Del("nokey")
	c.GetConn().Set(ctx, "gone", "x", 0)
	c.Del("gone")
	s := waitStats(c, func(s DualWriteStats) bool { return s.Sent >= 9 })
	if v, _ := rawGet(sp, 2, "hget", "h", "f"); v != "6" {
		t.Fatalf("h.f=%v stats=%+v", v, s)
	}
	if v, _ := rawGet(sp, 2, "hget", "h", "g"); v != "1.5" {
		t.Fatalf("h.g=%v", v)
	}
	if v, _ := rawGet(sp, 2, "smembers", "s"); fmt.Sprint(v) != "[m1]" {
		t.Fatalf("s=%v", v)
	}
	if v, _ := rawGet(sp, 2, "ttl", "k"); v.(int64) < 3000 {
		t.Fatalf("ttl=%v", v)
	}
	if v, _ := rawGet(sp, 2, "exists", "gone"); v != int64(0) {
		t.Fatal("gone still exists")
	}
	if v, _ := rawGet(sp, 1, "dbsize"); v != int64(0) {
		t.Fatal("secondary DB1 polluted")
	}
	// reads must not be mirrored
	q := c.DualWriteStats().Queued
	c.HGet("h", "f")
	c.HGetAll("h")
	time.Sleep(100 * time.Millisecond)
	if c.DualWriteStats().Queued != q {
		t.Fatal("reads were queued")
	}
	c.Close()
}

func TestDualWriteSecondaryDown(t *testing.T) {
	pp := startRedis(t)
	c := NewClient(&ClientOptions{Host: "127.0.0.1", Port: fmt.Sprint(pp), DualWrite: &DualWriteConfig{URL: "redis://127.0.0.1:1", QueueSize: 50}})
	st := time.Now()
	for i := 0; i < 2000; i++ {
		c.HIncrBy("h", "f", 1)
	}
	el := time.Since(st)
	if v, _ := c.HGet("h", "f"); v != "2000" {
		t.Fatalf("primary wrong %s", v)
	}
	s := waitStats(c, func(s DualWriteStats) bool { return s.Failed+s.Dropped >= 1 })
	t.Logf("2000 writes in %v, stats=%+v", el, s)
	if el > 3*time.Second || s.Failed+s.Dropped == 0 {
		t.Fatalf("primary slowed or no error counted: %v %+v", el, s)
	}
	c.Close()
}

func TestDualWritePrimaryDown(t *testing.T) {
	pp := startRedis(t)
	sp := startRedis(t)
	c := newDW(pp, sp, nil)
	c.HIncrBy("h", "f", 1)
	waitStats(c, func(s DualWriteStats) bool { return s.Sent >= 1 })
	// kill primary: writes fail on primary => must NOT be replayed
	rawGet(pp, 0, "shutdown", "nosave")
	time.Sleep(200 * time.Millisecond)
	before := c.DualWriteStats()
	c.HIncrBy("h", "f", 10)
	time.Sleep(200 * time.Millisecond)
	if after := c.DualWriteStats(); after.Queued != before.Queued {
		t.Fatalf("failed primary write replayed: %+v", after)
	}
	if v, _ := rawGet(sp, 2, "hget", "h", "f"); v != "1" {
		t.Fatalf("secondary=%v", v)
	}
	c.Close()
}

func TestDualWriteV2AndEnv(t *testing.T) {
	pp, sp := startRedis(t), startRedis(t)
	os.Setenv("ZZ_D_DUALWRITE_URL", fmt.Sprintf("redis://127.0.0.1:%d", sp))
	os.Setenv("ZZ_D_DUALWRITE_DB", "4")
	defer os.Unsetenv("ZZ_D_DUALWRITE_URL")
	defer os.Unsetenv("ZZ_D_DUALWRITE_DB")
	o := ApplyEnv("ZZ_D", &ClientOptions{Host: "127.0.0.1", Port: fmt.Sprint(pp)})
	if o.DualWrite == nil || o.DualWrite.DB != 4 {
		t.Fatal("env not applied")
	}
	v2 := NewV2Client(o)
	v2.HIncrBy("a", "f", 2)
	v2.HIncrByFloat("a", "g", 0.5)
	v2.SAdd("s", "x")
	for i := 0; i < 100 && v2.DualWriteStats().Sent < 3; i++ {
		time.Sleep(50 * time.Millisecond)
	}
	if v, _ := rawGet(sp, 4, "hget", "a", "f"); v != "2" {
		t.Fatalf("v2 f=%v %+v", v, v2.DualWriteStats())
	}
	if v, _ := rawGet(sp, 4, "sismember", "s", "x"); v != int64(1) {
		t.Fatal("v2 sadd")
	}
	v2.Close()
	// disabled by default
	if c := NewClient(&ClientOptions{Host: "127.0.0.1", Port: fmt.Sprint(pp)}); c.DualWriteStats() != (DualWriteStats{}) {
		t.Fatal("stats nonzero when disabled")
	} else {
		c.Close()
	}
}

func TestDualWriteLocksNotMirrored(t *testing.T) {
	pp, sp := startRedis(t), startRedis(t)
	c := newDW(pp, sp, nil)
	defer c.Close()
	c.GetConn().Set(ctx, "cron:lock:a:b", "x", 0)
	c.GetConn().SetNX(ctx, "srn_import_lock:1", "x", 0)
	c.GetConn().Set(ctx, "plain", "1", 0)
	time.Sleep(300 * time.Millisecond)
	if v, _ := rawGet(sp, 2, "GET", "plain"); v != "1" {
		t.Fatalf("plain key not mirrored: %v", v)
	}
	if n, _ := rawGet(sp, 2, "EXISTS", "cron:lock:a:b", "srn_import_lock:1"); n.(int64) != 0 {
		t.Fatalf("locks were mirrored: %v", n)
	}
}

func TestApplyEnvDualWrite(t *testing.T) {
	t.Setenv("RX_DUALWRITE_URL", "redis://:pw@10.0.0.1:6379")
	t.Setenv("RX_DUALWRITE_DB", "11")
	o := ApplyEnv("RX", &ClientOptions{})
	if o.DualWrite == nil || o.DualWrite.DB != 11 || o.DualWrite.URL == "" {
		t.Fatalf("env not applied: %+v", o.DualWrite)
	}
	if ApplyEnv("NONE", &ClientOptions{}).DualWrite != nil {
		t.Fatal("dual write must be off without env")
	}
}
