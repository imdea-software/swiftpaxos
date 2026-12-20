package accord

import (
	"math/rand"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/imdea-software/swiftpaxos/client"
	"github.com/imdea-software/swiftpaxos/state"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

// TestThroughput measures the throughput of the replicas of one process with
// the transactions of the Calvin micro-benchmark: each increments a counter
// of one hot key (of ACCORD_HOT) and of 9 cold ones (of ACCORD_COLD), from
// ACCORD_CLIENTS closed-loop clients per replica, for ACCORD_TPUT seconds.
// Skipped unless ACCORD_TPUT is set. Profile it with -cpuprofile.
func TestThroughput(t *testing.T) {
	secs := envInt("ACCORD_TPUT", 0)
	if secs == 0 {
		t.Skip("set ACCORD_TPUT to the duration in seconds")
	}
	n := envInt("ACCORD_N", 5)
	perRep := envInt("ACCORD_CLIENTS", 64)
	hot := envInt("ACCORD_HOT", 100)
	cold := envInt("ACCORD_COLD", 100000)
	shard := envInt("ACCORD_SHARD", 0) // replicas per shard (0: one shard)
	mp := envInt("ACCORD_MP", 10)      // % of transactions on two shards
	mode := os.Getenv("ACCORD_OPT")
	if mode == "" {
		mode = "local"
	}
	reps, addrs, _, _ := startCluster(t, n, shard, mode)
	lay := reps[0].lay
	shards := lay.NumShards()
	// a key of shard s among the first m keys of that shard
	keyOf := func(rnd *rand.Rand, s, m int) int64 {
		for {
			k := int64(rnd.Intn(m * shards))
			if lay.ShardOfKey(state.Key(k)) == s {
				return k
			}
		}
	}
	execHook = nil

	var done atomic.Bool
	var count atomic.Int64
	var lat atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for ci := 0; ci < n*perRep; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			c := dial(t, addrs[ci%n], int32(ci+1))
			rnd := rand.New(rand.NewSource(int64(ci)))
			for i := 0; !done.Load(); i++ {
				// the home shard, and another one for multi-partition ones
				home := rnd.Intn(shards)
				other := home
				if shards > 1 && rnd.Intn(100) < mp {
					other = (home + 1 + rnd.Intn(shards-1)) % shards
				}
				cmds := []state.Command{client.Incr(keyOf(rnd, home, hot), "f", 1)}
				for j := 0; j < 9; j++ {
					s := home
					if j%2 == 1 {
						s = other
					}
					cmds = append(cmds, client.Incr(int64(hot*shards)+keyOf(rnd, s, cold), "f", 1))
				}
				s := time.Now()
				if _, err := c.do(cmds, int32(i)); err != nil {
					if !done.Load() {
						t.Error(err)
					}
					return
				}
				lat.Add(int64(time.Since(s)))
				count.Add(1)
			}
		}(ci)
	}
	// leave out the first second
	time.Sleep(time.Second)
	c0, l0, t0 := count.Load(), lat.Load(), time.Now()
	time.Sleep(time.Duration(secs) * time.Second)
	c1, l1, t1 := count.Load(), lat.Load(), time.Now()
	done.Store(true)
	el := t1.Sub(t0).Seconds()
	tx := c1 - c0
	t.Logf("%d replicas, %d clients, hot %d: %.0f tx/s, mean latency %.2f ms (%s)",
		n, n*perRep, hot, float64(tx)/el, float64(l1-l0)/float64(tx)/1e6, time.Since(start).Round(time.Second))
	logPaths(t, reps)
	wg.Wait()
}
