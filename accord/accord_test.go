package accord

import (
	"bufio"
	"fmt"
	"math/rand"
	"net"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/imdea-software/swiftpaxos/client"
	"github.com/imdea-software/swiftpaxos/config"
	"github.com/imdea-software/swiftpaxos/dlog"
	"github.com/imdea-software/swiftpaxos/replica/defs"
	"github.com/imdea-software/swiftpaxos/state"
)

type execRec struct {
	id     TxnId
	ts     Ts
	cmds   []state.Command
	writes []KV
}

// the accordDeadline option of the test clusters (without the round trips
// measured at start-up, "on" amounts to off)
var testDeadline = ""

// the accordBacklog option of the test clusters
var testBacklog = ""

// the accordOneShot option of the test clusters (default: sync)
var testOneShot = ""

// below the ephemeral ports (32768 and up on Linux), which the connections of
// earlier clusters may hold
var portCounter int32 = 20000 + int32(os.Getpid()%1000)*10

func startCluster(t *testing.T, n, shardSize int, opt string) ([]*Replica, []string, *sync.Mutex, map[int32][]execRec) {
	closestPeers = false
	var mu sync.Mutex
	traces := make(map[int32][]execRec)
	execHook = func(rep int32, id TxnId, ts Ts, cmds []state.Command, writes []KV) {
		mu.Lock()
		traces[rep] = append(traces[rep], execRec{id, ts, cmds, writes})
		mu.Unlock()
	}
	basePort := int(atomic.AddInt32(&portCounter, 10))
	addrs := make([]string, n)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("127.0.0.1:%d", basePort+i)
	}
	reps := make([]*Replica, n)
	t.Cleanup(func() {
		execHook = nil
		for _, r := range reps {
			if r == nil {
				continue
			}
			r.Shutdown = true
			if r.Listener != nil {
				r.Listener.Close()
			}
			for _, p := range r.Peers {
				if p != nil {
					p.Close()
				}
			}
		}
	})
	conf := &config.Config{Proxy: &config.ProxyInfo{}, AccordOptimise: opt, AccordDeadline: testDeadline, AccordBacklog: testBacklog, AccordOneShot: testOneShot}
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reps[i] = New(fmt.Sprint("r", i), i, addrs, shardSize, conf, dlog.New("", false))
		}(i)
	}
	wg.Wait()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		ready := true
		for i, r := range reps {
			for j := range reps {
				if j != i && r.PeerWriters[j] == nil {
					ready = false
				}
			}
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cluster did not start")
		}
	}
	time.Sleep(500 * time.Millisecond)
	return reps, addrs, &mu, traces
}

type rawClient struct {
	id int32
	w  *bufio.Writer
	r  *bufio.Reader
}

func dial(t *testing.T, addr string, id int32) *rawClient {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return &rawClient{id, bufio.NewWriter(conn), bufio.NewReader(conn)}
}

func (c *rawClient) do(cmds []state.Command, seq int32) ([][]byte, error) {
	v, err := c.send(state.Command{Op: state.TXN, V: state.EncodeTxn(cmds)}, seq)
	if err != nil {
		return nil, err
	}
	vals, err := state.DecodeValues(v)
	if err != nil {
		return nil, err
	}
	res := make([][]byte, len(vals))
	for i := range vals {
		res[i] = vals[i]
	}
	return res, nil
}

func (c *rawClient) send(cmd state.Command, seq int32) (state.Value, error) {
	c.w.WriteByte(defs.PROPOSE)
	(&defs.Propose{CommandId: seq, ClientId: c.id, Command: cmd}).Marshal(c.w)
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	rep := &defs.ProposeReplyTS{}
	if err := rep.Unmarshal(c.r); err != nil {
		return nil, err
	}
	if rep.CommandId != seq {
		return nil, fmt.Errorf("unexpected reply %d != %d", rep.CommandId, seq)
	}
	return rep.Value, nil
}

func put(k int64, v string) state.Command {
	return state.Command{Op: state.PUT, K: state.Key(k), V: state.Value(v)}
}
func get(k int64) state.Command {
	return state.Command{Op: state.GET, K: state.Key(k), V: state.NIL()}
}

var modes = []string{"none", "local", "all"}

func TestFastQuorum(t *testing.T) {
	// the sizes of Shard.fastQuorumSize in the Java implementation:
	// Unoptimised and PrivilegedCoordinatorWithDeps
	for _, c := range []struct{ n, unopt, opt int }{{1, 1, 1}, {3, 3, 2}, {5, 4, 3}, {7, 6, 5}} {
		r := &Replica{n: c.n, f: (c.n - 1) / 2}
		if got := r.fastQuorum(false); got != c.unopt {
			t.Errorf("n=%d: unoptimised fast quorum %d, want %d", c.n, got, c.unopt)
		}
		if got := r.fastQuorum(true); got != c.opt {
			t.Errorf("n=%d: optimised fast quorum %d, want %d", c.n, got, c.opt)
		}
	}
}

func TestTxnsBasic(t *testing.T) {
	for _, mode := range modes {
		mode := mode
		t.Run(mode, func(t *testing.T) { testBasic(t, mode) })
	}
}

func testBasic(t *testing.T, mode string) {
	{
		{
			_, addrs, _, _ := startCluster(t, 6, 3, mode)
			c := dial(t, addrs[1], 1)
			if _, err := c.do([]state.Command{put(1, "a"), put(2, "b"), put(3, "c")}, 0); err != nil {
				t.Fatal(err)
			}
			vals, err := c.do([]state.Command{get(1), get(2), get(3), get(4)}, 1)
			if err != nil {
				t.Fatal(err)
			}
			if string(vals[0]) != "a" || string(vals[1]) != "b" || string(vals[2]) != "c" || len(vals[3]) != 0 {
				t.Fatalf("bad values %q", vals)
			}
			// a write followed by a read of the same key in one transaction
			vals, err = c.do([]state.Command{put(1, "z"), get(1)}, 2)
			if err != nil || string(vals[1]) != "z" {
				t.Fatalf("read own write: %q, %v", vals, err)
			}
			// single commands are one-command transactions
			if _, err := c.send(put(7, "x"), 3); err != nil {
				t.Fatal(err)
			}
			if v, err := c.send(get(7), 4); err != nil || string(v) != "x" {
				t.Fatalf("single GET returned %q, %v", v, err)
			}
			// column model, spanning both shards (keys 4 and 5)
			if _, err := c.do([]state.Command{client.Update(4, state.Row{"a": []byte("1"), "b": []byte("x")})}, 5); err != nil {
				t.Fatal(err)
			}
			vals, err = c.do([]state.Command{client.Incr(4, "a", 1), client.Incr(5, "c", 3), client.Incr(5, "c", -1)}, 6)
			if err != nil {
				t.Fatal(err)
			}
			if string(vals[0]) != "2" || string(vals[1]) != "3" || string(vals[2]) != "2" {
				t.Fatalf("INCR returned %q", vals)
			}
			vals, err = c.do([]state.Command{get(4), client.Delete(5), get(5)}, 7)
			if err != nil {
				t.Fatal(err)
			}
			if row, err := state.DecodeRow(vals[0]); err != nil || string(row["a"]) != "2" || string(row["b"]) != "x" || len(row) != 2 {
				t.Fatalf("row %v, %v", row, err)
			}
			if len(vals[2]) != 0 {
				t.Fatalf("deleted key returned %q", vals[2])
			}
			// the guard: counters 8 (shard 0) and 9 (shard 1) at -5 and 2
			if _, err := c.do([]state.Command{client.Incr(8, "f", -5), client.Incr(9, "f", 2)}, 8); err != nil {
				t.Fatal(err)
			}
			vals, err = c.do([]state.Command{state.Guard("f"), client.Incr(8, "f", 1), client.Incr(9, "f", 1)}, 9)
			if err != nil || string(vals[1]) != "-5" || string(vals[2]) != "2" {
				t.Fatalf("guard (sum -3) should write nothing: %q, %v", vals, err)
			}
			if _, err := c.do([]state.Command{client.Incr(9, "f", 10)}, 10); err != nil {
				t.Fatal(err)
			}
			vals, err = c.do([]state.Command{state.Guard("f"), client.Incr(8, "f", 1), client.Incr(9, "f", 1)}, 11)
			if err != nil || string(vals[1]) != "-4" || string(vals[2]) != "13" {
				t.Fatalf("guard (sum 7) should increment: %q, %v", vals, err)
			}
			// a malformed transaction has no result
			v, err := c.send(state.Command{Op: state.TXN, V: state.Value("junk")}, 12)
			if err != nil {
				t.Fatal(err)
			}
			if vals, err := state.DecodeValues(v); err != nil || len(vals) != 0 {
				t.Fatalf("malformed transaction returned %q, %v", vals, err)
			}
			// a guard on one shard (keys 10 and 12 of shard 0, at 0 and -3)
			if _, err := c.do([]state.Command{client.Incr(12, "f", -3)}, 13); err != nil {
				t.Fatal(err)
			}
			vals, err = c.do([]state.Command{client.Incr(10, "f", 1), state.Guard("f"), client.Incr(12, "f", 1)}, 14)
			if err != nil || string(vals[0]) != "0" || string(vals[2]) != "-3" {
				t.Fatalf("guard on one shard (sum -3) should write nothing: %q, %v", vals, err)
			}
			if _, err := c.do([]state.Command{client.Incr(10, "f", 5)}, 15); err != nil {
				t.Fatal(err)
			}
			vals, err = c.do([]state.Command{client.Incr(10, "f", 1), state.Guard("f"), client.Incr(12, "f", 1)}, 16)
			if err != nil || string(vals[0]) != "6" || string(vals[2]) != "-2" {
				t.Fatalf("guard on one shard (sum 2) should increment: %q, %v", vals, err)
			}
		}
	}
}

// TestCounters runs concurrent Calvin-like transactions (increments of a few
// hot counters, on one or two shards, half of them with a guard). Every increment
// must be counted once, and the values returned for a counter must be
// distinct.
func TestCounters(t *testing.T) {
	for _, mode := range modes {
		for _, cfg := range []struct{ n, shard int }{{5, 0}, {6, 3}} {
			mode, cfg := mode, cfg
			t.Run(fmt.Sprintf("%s_n%d_shard%d", mode, cfg.n, cfg.shard), func(t *testing.T) {
				testCounters(t, cfg.n, cfg.shard, mode)
			})
		}
	}
}

// TestDeadline runs the contended tests with deadline-ordered delivery of the
// PreAccepts, with a one-way latency of 20 ms (deadline.go).
func TestDeadline(t *testing.T) {
	testDeadline = "20ms"
	defer func() { testDeadline = "" }()
	for _, cfg := range []struct{ n, shard int }{{5, 0}, {6, 3}} {
		cfg := cfg
		t.Run(fmt.Sprintf("counters_n%d_shard%d", cfg.n, cfg.shard), func(t *testing.T) {
			reps := testCounters(t, cfg.n, cfg.shard, "local")
			held := 0
			for _, r := range reps {
				held += r.heldTotal
			}
			t.Logf("%d PreAccepts held", held)
			if held == 0 {
				t.Error("no PreAccept was held")
			}
		})
		t.Run(fmt.Sprintf("concurrent_n%d_shard%d", cfg.n, cfg.shard), func(t *testing.T) {
			testConcurrent(t, cfg.n, cfg.shard, "local", 16, 30)
		})
	}
}

// TestBacklog runs the contended tests without backlog execution
// (backlog.go), and with designated replicas chosen by key and at a fixed
// position (the other tests use the default, position 0), with every
// transaction executed by its coordinator (oneshot.go off). Without measured
// round trips, only a replica itself is nearby, so the coordinators delegate
// every transaction queued behind enough others, unless they are the
// designated replica.
func TestBacklog(t *testing.T) {
	testOneShot = "off"
	defer func() { testBacklog, testOneShot = "", "" }()
	for _, b := range []string{"off", "hash", "1"} {
		testBacklog = b
		for _, cfg := range []struct{ n, shard int }{{5, 0}, {6, 3}} {
			cfg := cfg
			t.Run(fmt.Sprintf("%s_counters_n%d_shard%d", b, cfg.n, cfg.shard), func(t *testing.T) {
				reps := testCounters(t, cfg.n, cfg.shard, "local")
				checkDelegated(t, reps)
			})
			t.Run(fmt.Sprintf("%s_concurrent_n%d_shard%d", b, cfg.n, cfg.shard), func(t *testing.T) {
				reps := testConcurrent(t, cfg.n, cfg.shard, "local", 16, 30)
				checkDelegated(t, reps)
			})
		}
	}
}

func checkDelegated(t *testing.T, reps []*Replica) {
	deleg, execd := 0, 0
	for _, r := range reps {
		deleg += r.delegTotal
		execd += r.execForTotal
	}
	t.Logf("%d transactions delegated, %d executed for others", deleg, execd)
	if testBacklog == "off" {
		if deleg != 0 || execd != 0 {
			t.Errorf("backlog off: %d delegated, %d executed for others", deleg, execd)
		}
		return
	}
	if deleg == 0 || deleg != execd {
		t.Errorf("%d delegated, %d executed for others", deleg, execd)
	}
}

// TestOneShot runs the tests with the execution of one-shot transactions by
// the replicas (oneshot.go), with the barrier (the default, also used by the
// other tests but TestBacklog) and without. In the counter tests, the guarded
// transactions on two shards take the coordinator path, on the same keys as
// the one-shot ones.
func TestOneShot(t *testing.T) {
	defer func() { testOneShot = "" }()
	for _, o := range []string{"sync", "nosync"} {
		testOneShot = o
		t.Run(o+"_basic", func(t *testing.T) { testBasic(t, "local") })
		for _, cfg := range []struct{ n, shard int }{{5, 0}, {6, 3}} {
			cfg := cfg
			t.Run(fmt.Sprintf("%s_counters_n%d_shard%d", o, cfg.n, cfg.shard), func(t *testing.T) {
				reps := testCounters(t, cfg.n, cfg.shard, "local")
				checkOneShot(t, reps, cfg.n > cfg.shard && cfg.shard > 0)
			})
		}
		for _, cfg := range []struct{ n, shard int }{{6, 3}, {9, 3}, {5, 0}} {
			cfg := cfg
			t.Run(fmt.Sprintf("%s_concurrent_n%d_shard%d", o, cfg.n, cfg.shard), func(t *testing.T) {
				reps := testConcurrent(t, cfg.n, cfg.shard, "local", 16, 30)
				checkOneShot(t, reps, false)
			})
		}
	}
}

// checkOneShot checks that the replicas executed one-shot transactions, and
// whether some transactions took the coordinator path.
func checkOneShot(t *testing.T, reps []*Replica, mixed bool) {
	// the replicas apply the last transactions after the clients get their
	// replies: wait until the counts are stable
	time.Sleep(200 * time.Millisecond)
	one, all := 0, 0
	for _, r := range reps {
		one += r.os.total
		all += r.executed
	}
	t.Logf("%d of %d executions one-shot", one, all)
	if one == 0 {
		t.Error("no one-shot execution")
	}
	if mixed && one == all {
		t.Error("no transaction took the coordinator path")
	}
	if !mixed && one != all {
		t.Errorf("%d executions not one-shot", all-one)
	}
}

// testCounters: clients increment counters of a few keys concurrently, half of
// them with a guard (which always holds); every value is returned once, and
// the counters end up at the number of increments.
func testCounters(t *testing.T, n, shard int, mode string) []*Replica {
	cfg := struct{ n, shard int }{n, shard}
	{
		{
			{
				reps, addrs, _, _ := startCluster(t, cfg.n, cfg.shard, mode)
				const clients, perCli, keys = 24, 25, 6
				var mu sync.Mutex
				count := make(map[int64]int)
				seen := make(map[int64]map[string]bool)
				var wg sync.WaitGroup
				for ci := 0; ci < clients; ci++ {
					wg.Add(1)
					go func(ci int) {
						defer wg.Done()
						c := dial(t, addrs[ci%cfg.n], int32(ci+1))
						rnd := rand.New(rand.NewSource(int64(ci)))
						for i := 0; i < perCli; i++ {
							ks := rnd.Perm(keys)[:3]
							var cmds []state.Command
							if ci%2 == 0 {
								cmds = append(cmds, state.Guard("f"))
							}
							off := len(cmds)
							for _, k := range ks {
								cmds = append(cmds, client.Incr(int64(k), "f", 1))
							}
							vals, err := c.do(cmds, int32(i))
							if err != nil {
								t.Error(err)
								return
							}
							mu.Lock()
							for j, k := range ks {
								count[int64(k)]++
								if seen[int64(k)] == nil {
									seen[int64(k)] = make(map[string]bool)
								}
								v := string(vals[j+off])
								if seen[int64(k)][v] {
									t.Errorf("key %d: value %s returned twice", k, v)
								}
								seen[int64(k)][v] = true
							}
							mu.Unlock()
						}
					}(ci)
				}
				wg.Wait()
				c := dial(t, addrs[0], 100)
				var cmds []state.Command
				for k := 0; k < keys; k++ {
					cmds = append(cmds, client.Incr(int64(k), "f", 0))
				}
				vals, err := c.do(cmds, 0)
				if err != nil {
					t.Fatal(err)
				}
				for k := 0; k < keys; k++ {
					if got, _ := strconv.Atoi(string(vals[k])); got != count[int64(k)] {
						t.Errorf("key %d: counter %d, %d increments", k, got, count[int64(k)])
					}
				}
				logPaths(t, reps)
				return reps
			}
		}
	}
}

func logPaths(t *testing.T, reps []*Replica) {
	fast, medium, slow := 0, 0, 0
	for _, r := range reps {
		fast += r.fast
		medium += r.medium
		slow += r.slow
	}
	t.Logf("%d fast, %d medium, %d slow paths", fast, medium, slow)
}

type obs struct {
	cmds       []state.Command
	vals       [][]byte
	start, end time.Time
	pid        int64
}

const privBase = 1 << 20

func TestConcurrentTxns(t *testing.T) {
	for _, mode := range modes {
		for _, cfg := range []struct{ n, shard int }{{6, 3}, {3, 0}, {5, 0}, {5, 1}} {
			mode, cfg := mode, cfg
			t.Run(fmt.Sprintf("%s_n%d_shard%d", mode, cfg.n, cfg.shard), func(t *testing.T) {
				testConcurrent(t, cfg.n, cfg.shard, mode, 16, 30)
			})
		}
	}
}

// testConcurrent runs random transactions (PUTs and GETs on a few keys, and a
// PUT on a private key that identifies the transaction) and checks that:
// every replica applies the transactions of its shard; the replicas of a
// shard write each key in the same order, which is that of the timestamps;
// each GET returns the value of the conflicting write with the highest lower
// timestamp; and the timestamp order of conflicting accesses, with the
// real-time order, is acyclic (strict serializability).
func testConcurrent(t *testing.T, n, shardSize int, mode string, clients, perCli int) []*Replica {
	reps, addrs, mu, traces := startCluster(t, n, shardSize, mode)
	lay := reps[0].lay
	const keys = 6
	all := make([][]obs, clients)
	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			c := dial(t, addrs[ci%n], int32(ci+1))
			rnd := rand.New(rand.NewSource(int64(ci)))
			for i := 0; i < perCli; i++ {
				pid := int64(privBase + ci*1000 + i)
				cmds := []state.Command{put(pid, "x")}
				for j := 0; j < 1+rnd.Intn(3); j++ {
					k := int64(rnd.Intn(keys))
					if rnd.Intn(2) == 0 {
						cmds = append(cmds, put(k, fmt.Sprintf("v%d.%d", pid, j)))
					} else {
						cmds = append(cmds, get(k))
					}
				}
				o := obs{cmds: cmds, pid: pid, start: time.Now()}
				vals, err := c.do(cmds, int32(i))
				if err != nil {
					t.Error(err)
					return
				}
				o.end, o.vals = time.Now(), vals
				all[ci] = append(all[ci], o)
			}
		}(ci)
	}
	wg.Wait()
	if t.Failed() {
		return reps
	}
	want := make(map[int32]int)
	for _, os := range all {
		for _, o := range os {
			for _, s := range lay.ShardsOf(o.cmds) {
				for _, r := range lay.Replicas(s) {
					want[r]++
				}
			}
		}
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		mu.Lock()
		ok := true
		for r, w := range want {
			if len(traces[r]) < w {
				ok = false
			}
		}
		mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicas did not apply everything: %v", want)
		}
	}
	checkForgotten(t, reps)
	mu.Lock()
	defer mu.Unlock()

	// timestamps of the transactions, by private key
	tsOf := make(map[int64]Ts)
	for _, tr := range traces {
		for _, e := range tr {
			for _, c := range e.cmds {
				if c.K >= privBase {
					if old, ok := tsOf[int64(c.K)]; ok && old != e.ts {
						t.Fatalf("txn %d: timestamps %v and %v", c.K, old, e.ts)
					}
					tsOf[int64(c.K)] = e.ts
				}
			}
		}
	}
	var txns []*obs
	for ci := range all {
		for i := range all[ci] {
			txns = append(txns, &all[ci][i])
		}
	}
	// the replicas of a shard write each key in the same order, by timestamp
	for s := 0; s < lay.NumShards(); s++ {
		var ref map[state.Key][]Ts
		for _, r := range lay.Replicas(s) {
			order := make(map[state.Key][]Ts)
			for _, e := range traces[r] {
				for _, w := range e.writes {
					if w.K < privBase {
						order[w.K] = append(order[w.K], e.ts)
					}
				}
			}
			for k, seq := range order {
				for i := 1; i < len(seq); i++ {
					if !seq[i-1].Less(seq[i]) {
						t.Fatalf("replica %d key %d: writes not in timestamp order: %v", r, k, seq)
					}
				}
			}
			if ref == nil {
				ref = order
			} else if fmt.Sprint(ref) != fmt.Sprint(order) {
				t.Fatalf("shard %d: replicas write in different orders", s)
			}
		}
	}
	// reads: replay the transactions in timestamp order
	sort.Slice(txns, func(i, j int) bool { return tsOf[txns[i].pid].Less(tsOf[txns[j].pid]) })
	store := make(map[state.Key]string)
	for _, o := range txns {
		for i, c := range o.cmds {
			switch c.Op {
			case state.PUT:
				store[c.K] = string(c.V)
			case state.GET:
				if string(o.vals[i]) != store[c.K] {
					t.Fatalf("txn %d (ts %v) read %q on key %d, expected %q", o.pid, tsOf[o.pid], o.vals[i], c.K, store[c.K])
				}
			}
		}
	}
	// strict serializability: conflicting transactions are ordered by their
	// timestamps; with the real-time order, this must be acyclic
	succ := make(map[int64][]int64)
	conflict := func(a, b *obs) bool {
		for _, x := range a.cmds {
			for _, y := range b.cmds {
				if x.K == y.K && (x.Op == state.PUT || y.Op == state.PUT) {
					return true
				}
			}
		}
		return false
	}
	for _, a := range txns {
		for _, b := range txns {
			if a == b {
				continue
			}
			if a.end.Before(b.start) || (conflict(a, b) && tsOf[a.pid].Less(tsOf[b.pid])) {
				succ[a.pid] = append(succ[a.pid], b.pid)
			}
		}
	}
	color := make(map[int64]int)
	var dfs func(int64) bool
	dfs = func(u int64) bool {
		color[u] = 1
		for _, v := range succ[u] {
			if color[v] == 1 || (color[v] == 0 && dfs(v)) {
				return true
			}
		}
		color[u] = 2
		return false
	}
	for _, o := range txns {
		if color[o.pid] == 0 && dfs(o.pid) {
			t.Fatal("not strictly serializable: cycle in the precedence graph")
		}
	}
	logPaths(t, reps)
	checkForgotten(t, reps)
	return reps
}

// checkForgotten checks that the replicas eventually forget every transaction.
func checkForgotten(t *testing.T, reps []*Replica) {
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		live := int64(0)
		for _, r := range reps {
			live += r.live.Load()
		}
		if live == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d transactions not forgotten", live)
		}
	}
}
