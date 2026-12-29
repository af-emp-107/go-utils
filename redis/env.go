package redis

import (
	"os"
	"strconv"
	"strings"
)

// ApplyEnv overlays Redis HA settings from env onto opts. prefix is the client role, e.g. "REDIS_SHARD_3",
// "REDIS_PRIMARY", "REDIS_CACHE_1". Nothing set = opts untouched = today's direct behaviour.
//
//	<P>_SENTINELS          h1:26379,h2:26379,h3:26379  (empty/unset = direct mode, Host/Port of opts)
//	<P>_SENTINEL_MASTER    master name (default "mymaster")
//	<P>_SENTINEL_PASSWORD  optional password for the sentinel processes (NOT the Redis password)
//	<P>_DB                 optional DB number override (cl1: counters 1, redis-1 data 2, cache 3, ...)
//	<P>_DUALWRITE_URL / _DUALWRITE_DB / _DUALWRITE_PASSWORD   (Phase 2, optional, off by default)
//
// Host/Port/Password stay whatever the caller already put in opts (old env/URL): in Sentinel mode Host/Port are
// ignored, Password/DB apply to whichever node is master. Rollback = unset <P>_SENTINELS.
func ApplyEnv(prefix string, opts *ClientOptions) *ClientOptions {
	if opts == nil {
		opts = &ClientOptions{}
	}
	if v := os.Getenv(prefix + "_SENTINELS"); strings.TrimSpace(v) != "" {
		opts.SentinelAddrs = splitCSV(v)
		opts.SentinelMaster = strings.TrimSpace(os.Getenv(prefix + "_SENTINEL_MASTER"))
		opts.SentinelPassword = os.Getenv(prefix + "_SENTINEL_PASSWORD")
	}
	if v := strings.TrimSpace(os.Getenv(prefix + "_DB")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			opts.DB = n
		}
	}
	if url := strings.TrimSpace(os.Getenv(prefix + "_DUALWRITE_URL")); url != "" {
		dw := &DualWriteConfig{URL: url, Password: os.Getenv(prefix + "_DUALWRITE_PASSWORD")}
		if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(prefix + "_DUALWRITE_DB"))); err == nil && n >= 0 {
			dw.DB = n
		}
		opts.DualWrite = dw
	}
	return opts
}

// SplitCSV is exported for consumers that parse their own "<P>_SENTINELS" value.
func SplitCSV(v string) []string { return splitCSV(v) }

func splitCSV(v string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
