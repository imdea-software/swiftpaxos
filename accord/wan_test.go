package accord

import (
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/imdea-software/swiftpaxos/client"
	"github.com/imdea-software/swiftpaxos/state"
)

// One-way delays between the 5 data centres of the AWS deployment (Singapore,
// Frankfurt, Ashburn, Osasco, Tokyo), in ms: half the round trips of the
// model (cassandra-evaluation, model/geometry.py, Geometry.first(5)).
var awsOWD = [5][5]float64{
	{0, 80.9, 110.4, 167.1, 34.9},
	{80.9, 0, 45.6, 101.3, 114.1},
	{110.4, 45.6, 0, 56.8, 74.3},
	{167.1, 101.3, 56.8, 0, 130.2},
	{34.9, 114.1, 74.3, 130.2, 0},
}

// one-way delay between two replicas of the same data centre
const intraOWD = 250 * time.Microsecond

// TestWAN runs the Calvin micro-benchmark on the AWS deployment simulated in
// one process: 5 data centres, 3 shards of 5 replicas (replica p is in data
// centre p mod 5, as with cluster.sh), and the one-way delays of awsOWD between
// the replicas (linkDelay). Clients are closed loops, ACCORD_CLIENTS per data
// centre, which send each transaction to the replica of its home shard in
// their data centre (client routing), or with ACCORD_ROUTE=0 to the replica
// of shard 0 there. A transaction increments 1 hot and 9 cold records of its
// home partition, or with probability ACCORD_MP % (default 10) 1 hot and 4
// cold records on each of 2 partitions; ACCORD_HOT hot records per partition
// (default 100, i.e. ci = 0.01). ACCORD_BACKLOG, ACCORD_DEADLINE and
// ACCORD_ONESHOT set the options (default: position 0, on with the simulated
// round trips, and sync), and ACCORD_MINDEPTH backlogMinDepth. It runs for
// ACCORD_WARM seconds (default 5), then measures for ACCORD_WAN seconds.
// Skipped unless ACCORD_WAN is set.
func TestWAN(t *testing.T) {
	secs := envInt("ACCORD_WAN", 0)
	if secs == 0 {
		t.Skip("set ACCORD_WAN to the duration in seconds")
	}
	perDC := envInt("ACCORD_CLIENTS", 200)
	hot := envInt("ACCORD_HOT", 100)
	cold := envInt("ACCORD_COLD", 100000)
	mp := envInt("ACCORD_MP", 10)
	route := envInt("ACCORD_ROUTE", 1) == 1
	warm := envInt("ACCORD_WARM", 5)
	defer func(d int) { backlogMinDepth = d }(backlogMinDepth)
	backlogMinDepth = envInt("ACCORD_MINDEPTH", backlogMinDepth)
	testBacklog, testDeadline = os.Getenv("ACCORD_BACKLOG"), os.Getenv("ACCORD_DEADLINE")
	testOneShot = os.Getenv("ACCORD_ONESHOT")
	defer func() { testBacklog, testDeadline, testOneShot = "", "", "" }()

	const dcs, shards = 5, 3
	dc := func(p int32) int { return int(p) % dcs }
	owd := func(from, to int32) time.Duration {
		if dc(from) == dc(to) {
			return intraOWD
		}
		return time.Duration(awsOWD[dc(from)][dc(to)] * float64(time.Millisecond))
	}
	linkDelay = owd
	testRTT = func(from, to int32) time.Duration { return 2 * owd(from, to) }
	defer func() { linkDelay, testRTT = nil, nil }()

	reps, addrs, _, _ := startCluster(t, dcs*shards, dcs, "local")
	execHook = nil
	lay := reps[0].lay

	type sample struct {
		end time.Time
		lat time.Duration
		dc  int
	}
	var done atomic.Bool
	var mu sync.Mutex
	var samples []sample
	var wg sync.WaitGroup
	for ci := 0; ci < dcs*perDC; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			g := ci % dcs
			conns := make([]*rawClient, shards)
			for s := range conns {
				if route || s == 0 {
					conns[s] = dial(t, addrs[lay.Replicas(s)[g]], int32(ci+1))
				}
			}
			rnd := rand.New(rand.NewSource(int64(ci)))
			// the i-th hot (cold) record of partition q
			hotKey := func(q int) int64 { return int64(q + shards*rnd.Intn(hot)) }
			coldKey := func(q int) int64 { return int64(q + shards*(hot+rnd.Intn(cold))) }
			var mine []sample
			for i := 0; !done.Load(); i++ {
				home := rnd.Intn(shards)
				parts := []int{home}
				if rnd.Intn(100) < mp {
					parts = append(parts, (home+1+rnd.Intn(shards-1))%shards)
				}
				var cmds []state.Command
				for _, q := range parts {
					cmds = append(cmds, client.Incr(hotKey(q), "f", 1))
					for j := 0; j < 9/len(parts); j++ {
						cmds = append(cmds, client.Incr(coldKey(q), "f", 1))
					}
				}
				c := conns[0]
				if route {
					c = conns[home]
				}
				s := time.Now()
				if _, err := c.do(cmds, int32(i)); err != nil {
					if !done.Load() {
						t.Error(err)
					}
					break
				}
				mine = append(mine, sample{time.Now(), time.Since(s), g})
			}
			mu.Lock()
			samples = append(samples, mine...)
			mu.Unlock()
		}(ci)
	}
	cpu := func() time.Duration {
		var ru syscall.Rusage
		syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
		return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
	}
	time.Sleep(time.Duration(warm) * time.Second)
	t0, c0 := time.Now(), cpu()
	time.Sleep(time.Duration(secs) * time.Second)
	t1, c1 := time.Now(), cpu()
	done.Store(true)
	wg.Wait()

	var lat []time.Duration
	perDCLat := make([][]time.Duration, dcs)
	for _, s := range samples {
		if s.end.After(t0) && !s.end.After(t1) {
			lat = append(lat, s.lat)
			perDCLat[s.dc] = append(perDCLat[s.dc], s.lat)
		}
	}
	pct := func(l []time.Duration, p float64) float64 {
		if len(l) == 0 {
			return 0
		}
		sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
		return float64(l[int(p*float64(len(l)-1))]) / 1e6
	}
	el := t1.Sub(t0).Seconds()
	deleg, one := 0, 0
	var barrier time.Duration
	for _, r := range reps {
		deleg += r.delegTotal
		one += r.os.total
		barrier += r.os.barrierTotal
	}
	t.Logf("backlog %q (min depth %d), one-shot %q, %d clients per DC, hot %d, MP %d%%, route %v: %.0f tx/s, p50 %.0f ms, p99 %.0f ms, CPU %.0f%%, %d delegated, %d one-shot executions",
		testBacklog, backlogMinDepth, testOneShot, perDC, hot, mp, route, float64(len(lat))/el, pct(lat, 0.5), pct(lat, 0.99),
		100*float64(c1-c0)/float64(t1.Sub(t0)), deleg, one)
	if testOneShot == "sync" && one > 0 {
		t.Logf("  barrier: %.2f ms on average", barrier.Seconds()*1e3/float64(one))
	}
	names := []string{"Sin", "Fra", "Ash", "Osa", "Tok"}
	for g := range perDCLat {
		t.Logf("  %s: %.0f tx/s, p50 %.0f ms, p99 %.0f ms", names[g], float64(len(perDCLat[g]))/el,
			pct(perDCLat[g], 0.5), pct(perDCLat[g], 0.99))
	}
	logPaths(t, reps)
}
