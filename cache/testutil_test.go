package cache

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func waitPort(t *testing.T, port int) {
	for i := 0; i < 100; i++ {
		if c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond); err == nil {
			c.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("port %d not up", port)
}

func startProc(t *testing.T, bin string, port int, args ...string) {
	p, err := exec.LookPath(bin)
	if err != nil {
		t.Skipf("%s not installed", bin)
	}
	cmd := exec.Command(p, args...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	waitPort(t, port)
}

func startRedis(t *testing.T, extra ...string) int {
	port := freePort(t)
	args := append([]string{"--port", fmt.Sprint(port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir", t.TempDir(), "--repl-diskless-sync-delay", "0"}, extra...)
	startProc(t, "redis-server", port, args...)
	return port
}

func listen(port int) (net.Listener, error) {
	return net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
}

// startSentinelSetup: master + replica + 3 sentinels (quorum 2). Returns master port, replica port, sentinel ports.
func startSentinelSetup(t *testing.T, name string) (int, int, []int) {
	mp := startRedis(t)
	rp := startRedis(t, "--replicaof", "127.0.0.1", fmt.Sprint(mp))
	var sp []int
	for i := 0; i < 3; i++ {
		port := freePort(t)
		dir := t.TempDir()
		conf := filepath.Join(dir, "s.conf")
		os.WriteFile(conf, []byte(fmt.Sprintf("port %d\nbind 127.0.0.1\ndir %s\nsentinel monitor %s 127.0.0.1 %d 2\nsentinel down-after-milliseconds %s 1000\nsentinel failover-timeout %s 5000\nsentinel parallel-syncs %s 1\n", port, dir, name, mp, name, name, name)), 0644)
		startProc(t, "redis-sentinel", port, conf)
		sp = append(sp, port)
	}
	// wait replica synced
	time.Sleep(2500 * time.Millisecond)
	return mp, rp, sp
}

func sentinelAddrs(sp []int) []string {
	var a []string
	for _, p := range sp {
		a = append(a, fmt.Sprintf("127.0.0.1:%d", p))
	}
	return a
}

func triggerFailover(t *testing.T, sentinelPort int, name string) {
	out, err := exec.Command("redis-cli", "-p", fmt.Sprint(sentinelPort), "SENTINEL", "failover", name).CombinedOutput()
	if err != nil {
		t.Fatalf("failover: %v %s", err, out)
	}
}

func masterPort(t *testing.T, sentinelPort int, name string) string {
	out, _ := exec.Command("redis-cli", "-p", fmt.Sprint(sentinelPort), "SENTINEL", "get-master-addr-by-name", name).Output()
	return string(out)
}
