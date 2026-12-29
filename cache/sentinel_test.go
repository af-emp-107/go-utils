package cache

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestSentinelFailoverCache(t *testing.T) {
	mc := startMemcached(t)
	mp, rp, sp := startSentinelSetup(t, "mymaster")
	_ = mp
	db := 3
	c := NewMultiClientV2(&Config{Prefix: "p", MCServer: fmt.Sprintf("127.0.0.1:%d", mc), CacheTime: 10, MaxConns: 4, Mode: "redis",
		RedisSentinels: sentinelAddrs(sp), RedisMaster: "mymaster", RedisDB: &db, Timeout: 500 * time.Millisecond})
	if c.Mode() != "redis" {
		t.Fatal("mode")
	}
	c.SetWithExpire("fk", obj{"f", 1}, 300)
	time.Sleep(500 * time.Millisecond)
	triggerFailover(t, sp[0], "mymaster")
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(masterPort(t, sp[1], "mymaster"), fmt.Sprint(rp)) {
		time.Sleep(200 * time.Millisecond)
	}
	var got bool
	for time.Now().Before(deadline) {
		var o obj
		c.DelFromMemory("fk")
		if _, ok := c.GetWithSet("fk", &o); ok && o.A == "f" {
			got = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !got {
		t.Fatal("cache did not read old data via new master after failover")
	}
	c.Set("after", obj{"a", 2})
	if _, ok := e2(c, "after"); !ok {
		t.Fatal("write after failover failed")
	}
}

func e2(c *MultiClient, k string) (obj, bool) {
	c.DelFromMemory(k)
	var o obj
	_, ok := c.GetWithSet(k, &o)
	return o, ok
}
