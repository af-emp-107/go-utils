package redis

import (
	"os"
	"strconv"
	"strings"
)

// ApplyEnv overlays the Redis single-instance Phase 2 settings from env onto opts. prefix is the client role,
// e.g. "REDIS_PRIMARY", "REDIS_CAP", "REDIS_STATS_V2". No Sentinel: Phase 2 only moves data into one Redis.
//
//	<P>_DUALWRITE_URL       redis://:pass@cl1-host:6379   (empty = dual write off, today's behaviour)
//	<P>_DUALWRITE_DB        target DB on cl1 (staging 11/12/13 for shard-3 DB 1/6/8, DB 2 for redis-1)
//	<P>_DUALWRITE_PASSWORD  optional, overrides the URL password
//
// Every write command done on the primary is also sent (async, best effort, never fails the request) to the
// secondary; reads are never mirrored. If no env is set opts is returned untouched.
func ApplyEnv(prefix string, opts *ClientOptions) *ClientOptions {
	if opts == nil {
		opts = &ClientOptions{}
	}
	url := strings.TrimSpace(os.Getenv(prefix + "_DUALWRITE_URL"))
	if url == "" {
		return opts
	}
	dw := &DualWriteConfig{URL: url, Password: os.Getenv(prefix + "_DUALWRITE_PASSWORD")}
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(prefix + "_DUALWRITE_DB"))); err == nil && n >= 0 {
		dw.DB = n
	}
	opts.DualWrite = dw
	return opts
}
