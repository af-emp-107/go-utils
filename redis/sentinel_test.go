package redis

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestDirectModeUnchanged(t *testing.T) {
	p := startRedis(t)
	c := NewClient(&ClientOptions{Host: "127.0.0.1", Port: fmt.Sprint(p), DB: 2})
	defer c.Close()
	c.HIncrBy("h", "f", 3)
	if v, ok := c.HGet("h", "f"); !ok || v != "3" {
		t.Fatalf("got %q %v", v, ok)
	}
	v2 := NewV2Client(&ClientOptions{Host: "127.0.0.1", Port: fmt.Sprint(p), DB: 2})
	defer v2.Close()
	if v2.HGet("h", "f") != "3" {
		t.Fatal("v2 direct read (same DB) failed")
	}
}

func TestApplyEnv(t *testing.T) {
	o := &ClientOptions{Host: "h", Port: "1"}
	ApplyEnv("ZZ_X", o)
	if len(o.SentinelAddrs) != 0 || o.DB != 0 {
		t.Fatal("must be untouched with no env")
	}
	os.Setenv("ZZ_X_SENTINELS", "a:1, b:2,c:3")
	os.Setenv("ZZ_X_SENTINEL_MASTER", "m1")
	os.Setenv("ZZ_X_DB", "5")
	defer os.Unsetenv("ZZ_X_SENTINELS")
	defer os.Unsetenv("ZZ_X_SENTINEL_MASTER")
	defer os.Unsetenv("ZZ_X_DB")
	ApplyEnv("ZZ_X", o)
	if strings.Join(o.SentinelAddrs, "|") != "a:1|b:2|c:3" || o.SentinelMaster != "m1" || o.DB != 5 {
		t.Fatalf("%+v", o)
	}
}

func TestSentinelFailover(t *testing.T) {
	mp, rp, sp := startSentinelSetup(t, "mymaster")
	opts := &ClientOptions{SentinelAddrs: sentinelAddrs(sp), DB: 3, MaxRetries: 5, MinRetryBackOff: 100 * time.Millisecond, MaxRetryBackOff: time.Second}
	c := NewClient(opts)
	defer c.Close()
	v2 := NewV2Client(opts)
	defer v2.Close()

	c.HIncrBy("k", "f", 1)
	v2.HIncrBy("k", "f", 1)
	if v, _ := c.HGet("k", "f"); v != "2" {
		t.Fatalf("pre-failover v=%q (master %d)", v, mp)
	}
	time.Sleep(500 * time.Millisecond) // replication
	t.Logf("replica DB3 hget: %s", func() string {
		o, _ := exec.Command("redis-cli", "-p", fmt.Sprint(rp), "-n", "3", "hget", "k", "f").Output()
		return string(o)
	}())

	triggerFailover(t, sp[0], "mymaster")
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(masterPort(t, sp[1], "mymaster"), fmt.Sprint(rp)) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !strings.Contains(masterPort(t, sp[1], "mymaster"), fmt.Sprint(rp)) {
		t.Fatal("failover did not complete")
	}
	// client must follow new master; retry loop because switch is async
	var ok bool
	for time.Now().Before(deadline) {
		if _, err := c.GetConn().HIncrBy(ctx, "k", "f", 1).Result(); err == nil {
			ok = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !ok {
		t.Fatal("go-redis client did not recover after failover")
	}
	if v, ok := c.HGet("k", "f"); !ok || v != "3" {
		t.Fatalf("data after failover v=%q ok=%v (want 3: replicated + new write)", v, ok)
	}
	// radix sentinel client
	ok = false
	for time.Now().Before(deadline) {
		if v2.HGet("k", "f") == "3" {
			ok = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !ok {
		t.Fatal("radix v2 sentinel client did not follow new master")
	}
}
