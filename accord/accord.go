// Package accord implements the failure-free path of Accord (the protocol of
// Cassandra-Accord, called Entente in its OSDI'26 paper) for strictly
// serializable transactions over a sharded, replicated store.
//
// The specification is Figure 14 (steady state, multi-partition, with the
// optimisation of §B.1 and the medium path) and Figure 12 (execution) of the
// paper; DESIGN.md describes what is implemented and what is left out
// (recovery, durability, epochs, ephemeral reads). Line numbers in comments
// refer to these figures.
//
// A client sends a transaction (a TXN command, or a single command) to a
// replica, which coordinates it:
//
//   - PreAccept: the replicas of each shard propose a timestamp (the initial
//     one, t0, unless they know a conflicting transaction with a higher
//     timestamp) and return the conflicting transactions with a lower t0.
//   - Fast path: a fast quorum of each shard proposed t0. The transaction
//     commits with t0 (with §B.1, after a FastAccept to the shards' initial
//     coordinators).
//   - Medium path: a slow quorum proposed t0, but not a fast quorum: an
//     Accept round, then Commit.
//   - Slow path: the coordinator Accepts the highest timestamp proposed, then
//     commits, and the transaction becomes stable after a quorum of CommitOK.
//   - Execution: once stable, the coordinator reads the keys of the
//     transaction from a nearby replica of each shard, which answers once the
//     conflicting transactions with a lower timestamp are executed there. It
//     computes the writes, answers the client, and sends them to every
//     replica (Apply).
//   - Backlog execution (backlog.go): if a read must wait behind other
//     transactions, the coordinator hands the execution over to the
//     designated replica of the contended key, so that the transactions of a
//     hot key are executed in one data centre.
//   - One-shot transactions (oneshot.go, on by default): every replica
//     executes its shard's part of a transaction whose shards need no values
//     from each other, once it is stable and ready there (after a barrier
//     across the shards, or without), and the coordinator reads the results.
//
// Transactions executed by every replica of their shards are forgotten: they
// are removed from the conflict lists (DESIGN.md, "Dependency sets").
package accord

import (
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/imdea-software/swiftpaxos/config"
	"github.com/imdea-software/swiftpaxos/dlog"
	"github.com/imdea-software/swiftpaxos/janus"
	"github.com/imdea-software/swiftpaxos/replica"
	"github.com/imdea-software/swiftpaxos/replica/defs"
	fastrpc "github.com/imdea-software/swiftpaxos/rpc"
	"github.com/imdea-software/swiftpaxos/state"
)

// Phases of a transaction at a replica.
const (
	INITIAL int8 = iota
	PREACCEPTED
	FASTACCEPTED
	ACCEPTED
	COMMITTED
	STABLE
)

// Use of the fast-path optimisation of §B.1 (fast quorums of n − e with
// e ≤ (n − f + 1)/2 instead of (n − f − 1)/2).
const (
	// never
	OptNone = iota
	// when the coordinator replicates every key of the transaction, as the
	// Java implementation does (TopologyCollector: PrivilegedCoordinatorWithDeps
	// only if the local node covers the transaction, Unoptimised otherwise)
	OptLocal
	// for every transaction, through Submit to the shards' initial
	// coordinators, as in the paper
	OptAll
)

// ParseOptimise reads the value of the accordOptimise option.
func ParseOptimise(s string) (int, error) {
	switch strings.ToLower(s) {
	case "", "local":
		return OptLocal, nil
	case "none":
		return OptNone, nil
	case "all":
		return OptAll, nil
	}
	return 0, fmt.Errorf("accordOptimise: %q is not one of none, local, all", s)
}

const (
	tickPeriod = 10 * time.Millisecond
	// a coordinator that has not heard from enough replicas to decide on the
	// fast path after this delay settles for the slow quorums it has
	fastTimeout = 2 * time.Second
	// forgotten transactions are remembered (as such) for between one and two
	// periods, for the dependencies on them still in flight
	tombstoneTicks = 1500
)

// Test hooks.
var (
	// called (from the replica event loop) when a replica applies a transaction
	execHook func(rep int32, id TxnId, ts Ts, cmds []state.Command, writes []KV)
	// measure latencies to peers at startup, to pick the nearest replicas
	closestPeers = true
	// if set, the round trips to the peers, instead of measuring them
	testRTT func(from, to int32) time.Duration
)

// access is a key accessed by a transaction on a shard.
type access struct {
	k     state.Key
	write bool
}

// txn is what a replica knows about a transaction.
type txn struct {
	id        TxnId
	shards    uint64
	cmds      []state.Command // those of this replica's shard
	acc       []access
	recorded  bool // registered in the conflict lists
	dead      bool // forgotten: its entries in the conflict lists are dead
	phase     int8
	ts        Ts
	deps      []TxnId
	depsPlus  []TxnId
	coordFast bool
	// a Stable message arrived before the Commit
	stableEarly bool

	executed bool
	apply    *Apply  // received, not yet applied
	readers  []int32 // Read requests waiting
	notify   []int32 // readers to tell if the Read must wait (backlog.go)
	// executed by the replicas (oneshot.go): Ready sent, when, the shards
	// whose Ready arrived, and the results of the shard's commands
	oneShot   bool
	readySent bool
	readyAt   time.Time
	syncs     uint64
	results   []KV
	// execution: deps and depsPlus before next are satisfied
	next      int
	waitingOn *txn
	waiters   []*txn

	mark uint64 // visit stamp of conflict scans

	// diagnostics of the reads: arrival of the first Read, and what blocked it
	readAt             time.Time
	blockedUncommitted bool // by a dependency not yet committed
	blockedUnexecuted  bool // by one with a lower timestamp, not yet executed
}

// kent is an entry of the conflict list of a key.
type kent struct {
	x     *txn
	write bool
}

// keyState is the conflict list of a key, and the largest timestamps and
// initial timestamps of the transactions forgotten from it (all, and writes).
type keyState struct {
	ents       []kent
	dead       int // entries of forgotten transactions, removed lazily
	tsAll, tsW Ts
	t0All, t0W Ts
	// the largest initial timestamp recorded (deadline.go: contention)
	lastId TxnId
}

// shardCoord is the coordinator's view of a shard of a transaction.
type shardCoord struct {
	cmds      []state.Command
	replicas  []int32
	pc        int32 // initial coordinator of the shard (§B.1)
	replies   map[int32]*PreAcceptOK
	coordFast bool
	pcReplied bool
	accepts   map[int32][]TxnId
	commitOKs map[int32]bool
	fastOK    bool
	deps      []TxnId
	depsPlus  []TxnId
	read      bool
	vals      []KV
	// the replica read from must wait (backlog.go), and the key it named,
	// with the number of transactions queued before
	waited    bool
	waitKey   state.Key
	waitDepth int
}

const (
	cPreAccept = iota
	cFastAccept
	cAccept
	cCommit
	cRead
	cDelegated // executed by a designated replica (backlog.go)
	cApply
)

type coordState struct {
	client   *defs.GPropose
	txn      bool // the client sent a TXN command (otherwise, a single command)
	cmds     []state.Command
	shards   []int
	mask     uint64
	sh       map[int]*shardCoord
	opt      bool
	fastQ    int
	phase    int
	start    time.Time
	timedOut bool
	ts       Ts
	fastAcks int
	reads    int
	applied  map[int32]bool
	total    int // replicas of the shards of the transaction
	// the coordinator this replica executes the transaction for (backlog.go),
	// -1 if it coordinates it
	execFor int32
	// whether to delegate the transaction is decided (backlog.go)
	decided bool
	// executed by the replicas (oneshot.go)
	oneShot bool
}

type Replica struct {
	*replica.Replica

	lay      janus.Layout
	shard    int
	n, f     int
	optimise int
	backlog  int // designated replicas (backlog.go)
	oneShot  int // execution of one-shot transactions (oneshot.go)

	msgs                                                chan fastrpc.Serializable
	submitRPC, preAcceptRPC, preAcceptOKRPC             uint8
	fastAcceptRPC, fastAcceptOKRPC, acceptRPC           uint8
	acceptOKRPC, commitRPC, commitOKRPC, stableRPC      uint8
	readRPC, readOKRPC, applyRPC, appliedRPC, forgetRPC uint8
	readWaitRPC, delegateRPC, resultRPC, readyRPC       uint8

	hlc uint64
	// the data of this replica's shard. A hash map rather than the replica's
	// State (a tree, for SCAN, which Accord does not support): writing 10 keys
	// per transaction in the tree took a quarter of the event loop
	store  map[state.Key]state.Value
	txns   map[TxnId]*txn
	keys   map[state.Key]*keyState
	coords map[TxnId]*coordState
	// transactions executed for their coordinators (backlog.go)
	execs  map[TxnId]*coordState
	gone   [2]map[TxnId]struct{}
	stamp  uint64
	ticks  int
	forget []TxnId
	ready  []*txn
	selfq  []fastrpc.Serializable

	out     []*outbox // per peer (net.go)
	replies chan clientReply

	fast, medium, slow       int
	executed                 int
	delegated, executedFor   int // since the last report (backlog.go)
	delegTotal, execForTotal int // since the start (read by the tests)
	os                       oneShotStats
	// smallest round trip to each peer measured at start-up, in nanoseconds
	// (nil if not measured)
	rtt []int64
	// time the event loop spent handling messages since the last report
	busy       time.Duration
	lastReport time.Time
	live       atomic.Int64 // transactions known (read by the tests)

	// deadline-ordered delivery of contended PreAccepts (deadline.go)
	deadlineOpt time.Duration
	deadlineY   uint64 // Y, in microseconds (0: off)
	held        heldQueue
	heldKeys    map[state.Key]int
	wakeAt      time.Time
	dl          deadlineStats
	rd          readStats
	heldTotal   int // PreAccepts held (read by the tests)
}

// New creates an Accord replica. shardSize is the number of replicas per shard
// (0 means that every replica replicates everything).
func New(alias string, id int, peerAddrList []string, shardSize int, conf *config.Config, logger *dlog.Logger) *Replica {
	lay := janus.NewLayout(len(peerAddrList), shardSize)
	if lay.N%lay.ShardSize != 0 {
		logger.Fatal("accord: ", lay.N, " replicas cannot be split in shards of ", lay.ShardSize)
	}
	if lay.NumShards() > 64 {
		logger.Fatal("accord: at most 64 shards are supported")
	}
	opt, err := ParseOptimise(conf.AccordOptimise)
	if err != nil {
		logger.Fatal(err)
	}
	dopt, err := ParseDeadline(conf.AccordDeadline)
	if err != nil {
		logger.Fatal(err)
	}
	bopt, err := ParseBacklog(conf.AccordBacklog)
	if err != nil {
		logger.Fatal(err)
	}
	if bopt >= lay.ShardSize {
		logger.Fatal("accordBacklog: position ", bopt, " in shards of ", lay.ShardSize, " replicas")
	}
	oopt, err := ParseOneShot(conf.AccordOneShot)
	if err != nil {
		logger.Fatal(err)
	}
	r := &Replica{
		Replica:  replica.New(alias, id, lay.F(), peerAddrList, true, true, false, conf, logger),
		lay:      lay,
		shard:    lay.ShardOfReplica(int32(id)),
		n:        lay.ShardSize,
		f:        lay.F(),
		optimise: opt,
		backlog:  bopt,
		oneShot:  oopt,
		msgs:     make(chan fastrpc.Serializable, defs.CHAN_BUFFER_SIZE),
		store:    make(map[state.Key]state.Value),
		txns:     make(map[TxnId]*txn),
		keys:     make(map[state.Key]*keyState),
		coords:   make(map[TxnId]*coordState),
		execs:    make(map[TxnId]*coordState),
		replies:  make(chan clientReply, defs.CHAN_BUFFER_SIZE),

		deadlineOpt: dopt,
		heldKeys:    make(map[state.Key]int),
	}
	r.out = make([]*outbox, len(peerAddrList))
	for p := range r.out {
		r.out[p] = newOutbox()
	}
	r.gone[0], r.gone[1] = make(map[TxnId]struct{}), make(map[TxnId]struct{})
	reg := func(m fastrpc.Serializable) uint8 { return r.RPC.Register(m, r.msgs) }
	r.submitRPC = reg(new(Submit))
	r.preAcceptRPC = reg(new(PreAccept))
	r.preAcceptOKRPC = reg(new(PreAcceptOK))
	r.fastAcceptRPC = reg(new(FastAccept))
	r.fastAcceptOKRPC = reg(new(FastAcceptOK))
	r.acceptRPC = reg(new(Accept))
	r.acceptOKRPC = reg(new(AcceptOK))
	r.commitRPC = reg(new(Commit))
	r.commitOKRPC = reg(new(CommitOK))
	r.stableRPC = reg(new(Stable))
	r.readRPC = reg(new(Read))
	r.readOKRPC = reg(new(ReadOK))
	r.applyRPC = reg(new(Apply))
	r.appliedRPC = reg(new(Applied))
	r.forgetRPC = reg(new(Forget))
	r.readWaitRPC = reg(new(ReadWait))
	r.delegateRPC = reg(new(Delegate))
	r.resultRPC = reg(new(Result))
	r.readyRPC = reg(new(Ready))

	go r.run()
	return r
}

func (r *Replica) run() {
	r.ConnectToPeers()
	if testRTT != nil {
		r.M.Lock()
		for p := range r.MinLatencies {
			if int32(p) != r.Id {
				r.MinLatencies[p] = int64(testRTT(r.Id, int32(p)))
			}
		}
		r.M.Unlock()
		r.orderPeers()
	} else if closestPeers {
		r.ComputeClosestPeers()
		r.orderPeers()
	}
	r.initDeadline(r.deadlineOpt)
	for p := range r.out {
		if int32(p) != r.Id {
			go r.flusher(int32(p), r.out[p])
		}
	}
	go r.replier()
	go r.WaitForClientConnections()

	// A goroutine turns the ticks into messages: a timer channel in the select
	// below made Go read the clock at every iteration (13% of the event loop).
	go func() {
		tick := time.NewTicker(tickPeriod)
		defer tick.Stop()
		for range tick.C {
			if r.Shutdown {
				return
			}
			r.msgs <- tickMsg{}
		}
	}()
	r.lastReport = time.Now()
	for !r.Shutdown {
		select {
		case m := <-r.ProposeChan:
			s := time.Now()
			r.handlePropose(m)
			r.drain()
			r.busy += time.Since(s)
		case m := <-r.msgs:
			s := time.Now()
			r.dispatch(m)
			r.drain()
			r.busy += time.Since(s)
		}
	}
}

// drain delivers the messages a replica sent to itself, and executes what
// became executable, until neither is left.
func (r *Replica) drain() {
	for len(r.selfq) > 0 || len(r.ready) > 0 {
		for len(r.selfq) > 0 {
			m := r.selfq[0]
			r.selfq = r.selfq[1:]
			r.dispatch(m)
		}
		for len(r.ready) > 0 {
			x := r.ready[len(r.ready)-1]
			r.ready = r.ready[:len(r.ready)-1]
			r.progress(x)
		}
	}
}

func (r *Replica) dispatch(m fastrpc.Serializable) {
	switch m := m.(type) {
	case *Submit:
		r.handleSubmit(m)
	case *PreAccept:
		r.handlePreAccept(m)
	case *PreAcceptOK:
		r.handlePreAcceptOK(m)
	case *FastAccept:
		r.handleFastAccept(m)
	case *FastAcceptOK:
		r.handleFastAcceptOK(m)
	case *Accept:
		r.handleAccept(m)
	case *AcceptOK:
		r.handleAcceptOK(m)
	case *Commit:
		r.handleCommit(m)
	case *CommitOK:
		r.handleCommitOK(m)
	case *Stable:
		r.handleStable(m)
	case *Read:
		r.handleRead(m)
	case *ReadOK:
		r.handleReadOK(m)
	case *Apply:
		r.handleApply(m)
	case *Applied:
		r.handleApplied(m)
	case *Forget:
		r.handleForget(m)
	case *ReadWait:
		r.handleReadWait(m)
	case *Delegate:
		r.handleDelegate(m)
	case *Result:
		r.handleResult(m)
	case *Ready:
		r.handleReady(m)
	case tickMsg:
		r.onTick()
	case deadlineMsg:
		r.onDeadline()
	}
}

// send delivers a message, to this replica through selfq (handled once the
// current handler returns, without the network).
func (r *Replica) send(p int32, code uint8, m fastrpc.Serializable) {
	if p == r.Id {
		r.selfq = append(r.selfq, m)
		return
	}
	var due time.Time
	if linkDelay != nil {
		due = time.Now().Add(linkDelay(r.Id, p))
	}
	r.out[p].put(code, m, due)
}

// ---- helpers ----

// now returns a new timestamp of this replica (hybrid logical clock).
func (r *Replica) now() Ts { return r.uniqueAtLeast(0) }

// uniqueAtLeast returns a timestamp of this replica, never returned before,
// at least the physical clock and t. Every timestamp a replica produces (an
// initial one or a proposal) comes from here, so that two transactions never
// get the same timestamp (Node.uniqueNow in Java).
func (r *Replica) uniqueAtLeast(t uint64) Ts {
	if p := uint64(time.Now().UnixMicro()); p > t {
		t = p
	}
	if t <= r.hlc {
		t = r.hlc + 1
	}
	r.hlc = t
	return Ts{t, r.Id}
}

// observe moves the clock past a timestamp received from another replica.
func (r *Replica) observe(t Ts) {
	if t.T > r.hlc {
		r.hlc = t.T
	}
}

func (r *Replica) get(id TxnId) *txn {
	x := r.txns[id]
	if x == nil {
		x = &txn{id: id}
		r.txns[id] = x
		r.live.Add(1)
	}
	return x
}

func (r *Replica) forgotten(id TxnId) bool {
	_, a := r.gone[0][id]
	_, b := r.gone[1][id]
	return a || b
}

// nearestOf returns the nearest replica of shard s (this one if it is a replica of s).
// orderPeers orders the peers by the smallest round trip measured to them
// (ComputeClosestPeers orders them by the sum of the round trips over the
// beacons sent, which lost or late replies skew: on AWS, it put replicas of
// the same zone behind others on other continents).
func (r *Replica) orderPeers() {
	r.M.Lock()
	rtt := append([]int64(nil), r.MinLatencies...)
	r.M.Unlock()
	order := make([]int32, 0, r.N)
	for p := int32(0); p < int32(r.N); p++ {
		if p != r.Id {
			order = append(order, p)
		}
	}
	unknown := func(p int32) bool { return rtt[p] <= 0 }
	sort.SliceStable(order, func(i, j int) bool {
		a, b := order[i], order[j]
		if unknown(a) != unknown(b) {
			return !unknown(a)
		}
		return rtt[a] < rtt[b]
	})
	r.PreferredPeerOrder = append(order, r.Id)
	r.rtt = rtt
	var b strings.Builder
	for _, p := range order {
		fmt.Fprintf(&b, " %d:%.1f", p, float64(rtt[p])/1e6)
	}
	r.Printf("accord: peers by smallest round trip (ms):%s", b.String())
}

func (r *Replica) nearestOf(s int) int32 {
	if s == r.shard {
		return r.Id
	}
	for _, p := range r.PreferredPeerOrder {
		if p != r.Id && r.lay.ShardOfReplica(p) == s {
			return p
		}
	}
	return r.lay.Replicas(s)[0]
}

// fastQuorum returns the size of the fast quorum of a shard: n − e with
// e = (n − f − 1)/2, or (n − f + 1)/2 with the optimisation of §B.1, and
// e ≤ f. For n = 5 they are 4 and 3, as Shard.fastQuorumSize in Java.
func (r *Replica) fastQuorum(opt bool) int {
	e := (r.n - r.f - 1) / 2
	if opt {
		e = (r.n - r.f + 1) / 2
	}
	if e > r.f {
		e = r.f
	}
	if e < 0 {
		e = 0
	}
	return r.n - e
}

func accessOf(cmds []state.Command) []access {
	var acc []access
	for _, c := range cmds {
		if !state.HasKey(c.Op) {
			continue
		}
		w := state.IsWrite(c.Op)
		found := false
		for i := range acc {
			if acc[i].k == c.K {
				acc[i].write = acc[i].write || w
				found = true
			}
		}
		if !found {
			acc = append(acc, access{c.K, w})
		}
	}
	return acc
}

// shardCmds returns the commands of a transaction on shard s.
func (r *Replica) shardCmds(cmds []state.Command, s int) []state.Command {
	var res []state.Command
	for _, c := range cmds {
		if state.HasKey(c.Op) && r.lay.ShardOfKey(c.K) == s {
			res = append(res, c)
		}
	}
	return res
}

func shardMask(ss []int) uint64 {
	var m uint64
	for _, s := range ss {
		m |= 1 << uint(s)
	}
	return m
}

func union(sets ...[]TxnId) []TxnId {
	seen := make(map[TxnId]struct{})
	var res []TxnId
	for _, s := range sets {
		for _, id := range s {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				res = append(res, id)
			}
		}
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Less(res[j]) })
	return res
}

// ---- conflicts ----

// conflicting calls f on each transaction other than self in the conflict
// lists of the given accesses that conflicts with them (once each).
func (r *Replica) conflicting(acc []access, self *txn, f func(y *txn)) {
	r.stamp++
	for _, a := range acc {
		ks := r.keys[a.k]
		if ks == nil {
			continue
		}
		for _, e := range ks.ents {
			if e.x != self && !e.x.dead && e.x.mark != r.stamp && (a.write || e.write) {
				e.x.mark = r.stamp
				f(e.x)
			}
		}
	}
}

// forgottenMax returns the largest timestamp and initial timestamp of the
// forgotten transactions that conflict with the given accesses.
func (r *Replica) forgottenMax(acc []access) (ts, t0 Ts) {
	for _, a := range acc {
		if ks := r.keys[a.k]; ks != nil {
			if a.write {
				ts, t0 = maxTs(ts, ks.tsAll), maxTs(t0, ks.t0All)
			} else {
				ts, t0 = maxTs(ts, ks.tsW), maxTs(t0, ks.t0W)
			}
		}
	}
	return
}

// depsBelow returns the conflicting transactions with an initial timestamp
// lower than bound (lines 12 and 36).
func (r *Replica) depsBelow(x *txn, bound Ts) []TxnId {
	var d []TxnId
	r.conflicting(x.acc, x, func(y *txn) {
		if y.id.Less(bound) {
			d = append(d, y.id)
		}
	})
	return d
}

// record registers a transaction in the conflict lists of its keys.
func (r *Replica) record(x *txn, shards uint64, cmds []state.Command) {
	if x.recorded {
		return
	}
	x.recorded = true
	x.shards = shards
	x.cmds = cmds
	x.acc = accessOf(cmds)
	for _, a := range x.acc {
		ks := r.keys[a.k]
		if ks == nil {
			ks = &keyState{}
			r.keys[a.k] = ks
		}
		ks.ents = append(ks.ents, kent{x, a.write})
		ks.lastId = maxTs(ks.lastId, x.id)
	}
}

// unrecord removes a transaction from the conflict lists of its keys.
func (r *Replica) unrecord(x *txn) {
	for _, a := range x.acc {
		ks := r.keys[a.k]
		if ks == nil {
			continue
		}
		// the entry stays until dead ones are half of the list (finding it
		// in the list of a hot key took 15% of the event loop)
		ks.dead++
		if 2*ks.dead >= len(ks.ents) {
			live := ks.ents[:0]
			for _, e := range ks.ents {
				if !e.x.dead && e.x != x {
					live = append(live, e)
				}
			}
			for i := len(live); i < len(ks.ents); i++ {
				ks.ents[i] = kent{}
			}
			ks.ents, ks.dead = live, 0
		}
		ks.tsAll, ks.t0All = maxTs(ks.tsAll, x.ts), maxTs(ks.t0All, x.id)
		if a.write {
			ks.tsW, ks.t0W = maxTs(ks.tsW, x.ts), maxTs(ks.t0W, x.id)
		}
	}
	x.recorded = false
	x.dead = true
}

// ---- coordinator ----

// txnOf returns the commands of a client command: those of a TXN command (nil
// if it is malformed, or contains a SCAN, which is not supported), or the
// command itself.
func txnOf(c *state.Command) (cmds []state.Command, txn bool) {
	switch c.Op {
	case state.NONE, state.SCAN, state.GUARD:
		return nil, false
	case state.TXN:
		cmds, err := state.DecodeTxn(c.V)
		if err != nil {
			return nil, true
		}
		for i := range cmds {
			if op := cmds[i].Op; op == state.NONE || op == state.TXN || op == state.SCAN || op > state.GUARD {
				return nil, true
			}
		}
		return cmds, true
	}
	return []state.Command{*c}, false
}

// shardsOf returns the shards of the commands, in increasing order.
func (r *Replica) shardsOf(cmds []state.Command) []int {
	var ss []int
	seen := make([]bool, r.lay.NumShards())
	for _, c := range cmds {
		if state.HasKey(c.Op) && !seen[r.lay.ShardOfKey(c.K)] {
			seen[r.lay.ShardOfKey(c.K)] = true
			ss = append(ss, r.lay.ShardOfKey(c.K))
		}
	}
	sort.Ints(ss)
	return ss
}

func (r *Replica) handlePropose(m *defs.GPropose) {
	cmds, isTxn := txnOf(&m.Command)
	cs := &coordState{client: m, txn: isTxn, cmds: cmds, start: time.Now(), execFor: -1}
	cs.shards = r.shardsOf(cmds)
	if len(cs.shards) == 0 {
		r.reply(cs, make([]state.Value, len(cmds)))
		return
	}
	id := r.now() // line 3
	cs.mask = shardMask(cs.shards)
	cs.opt = r.optimise == OptAll ||
		(r.optimise == OptLocal && len(cs.shards) == 1 && cs.shards[0] == r.shard)
	cs.fastQ = r.fastQuorum(cs.opt)
	var guards []state.Command
	if r.oneShot != OneShotOff {
		if cs.oneShot, guards = oneShotOf(cmds, len(cs.shards)); cs.oneShot {
			r.os.coordinated++
		} else {
			guards = nil
		}
	}
	cs.sh = make(map[int]*shardCoord, len(cs.shards))
	for _, s := range cs.shards {
		sc := &shardCoord{
			cmds:      r.shardCmds(cmds, s),
			replicas:  r.lay.Replicas(s),
			replies:   make(map[int32]*PreAcceptOK),
			accepts:   make(map[int32][]TxnId),
			commitOKs: make(map[int32]bool),
		}
		if len(guards) > 0 { // a one-shot transaction on one shard: its guards go to the replicas
			sc.cmds = append(guards, sc.cmds...)
		}
		if cs.opt {
			sc.pc = r.nearestOf(s)
		}
		cs.sh[s] = sc
		cs.total += len(sc.replicas)
	}
	cs.applied = make(map[int32]bool, cs.total)
	r.coords[id] = cs
	for _, s := range cs.shards {
		sc := cs.sh[s]
		if cs.opt { // line 5
			r.send(sc.pc, r.submitRPC, &Submit{Id: id, Shards: cs.mask, Cmds: sc.cmds})
			continue
		}
		pa := &PreAccept{Id: id, Shards: cs.mask, Cmds: sc.cmds}
		for _, p := range sc.replicas { // line 4
			r.send(p, r.preAcceptRPC, pa)
		}
	}
}

// handleSubmit: lines 6-8, at the initial coordinator of a shard.
func (r *Replica) handleSubmit(m *Submit) {
	r.observe(m.Id)
	acc := accessOf(m.Cmds)
	coordFast := true
	var d0 []TxnId
	r.conflicting(acc, r.txns[m.Id], func(y *txn) {
		if m.Id.Less(y.id) {
			coordFast = false
		} else if y.id.Less(m.Id) {
			d0 = append(d0, y.id)
		}
	})
	if _, t0 := r.forgottenMax(acc); m.Id.Less(t0) {
		coordFast = false
	}
	pa := &PreAccept{Id: m.Id, Shards: m.Shards, Cmds: m.Cmds, Opt: 1, CoordFast: boolByte(coordFast)}
	if coordFast {
		pa.D0 = d0
	}
	for _, p := range r.lay.Replicas(r.shard) {
		r.send(p, r.preAcceptRPC, pa)
	}
}

func (r *Replica) handlePreAcceptOK(m *PreAcceptOK) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != cPreAccept {
		return
	}
	sc := cs.sh[r.lay.ShardOfReplica(m.Replica)]
	if sc == nil {
		return
	}
	sc.replies[m.Replica] = m
	if len(sc.replies) == 1 || m.Replica == sc.pc {
		sc.coordFast = m.CoordFast == 1
	}
	if cs.opt && m.Replica == sc.pc {
		sc.pcReplied = true
	}
	r.checkPreAccepted(m.Id, cs)
}

// checkPreAccepted implements lines 16-23. Once a slow quorum of each shard
// answered (including the shard's initial coordinator, with §B.1), the
// transaction takes the fast path if a fast quorum of each shard proposed
// t0, and otherwise goes to the Accept phase as soon as a fast quorum is out
// of reach in some shard (or fastTimeout expired).
func (r *Replica) checkPreAccepted(id TxnId, cs *coordState) {
	if cs.phase != cPreAccept {
		return
	}
	fast, decided := true, true
	for _, s := range cs.shards {
		sc := cs.sh[s]
		if len(sc.replies) < r.n-r.f || (cs.opt && !sc.pcReplied) {
			return
		}
		need := cs.fastQ
		if cs.opt && !sc.coordFast && need < r.n {
			need++ // line 20: a fast quorum without the initial coordinator
		}
		agree := 0
		for _, rep := range sc.replies {
			if rep.Ts == id {
				agree++
			}
		}
		if agree >= need {
			continue
		}
		fast = false
		if !cs.timedOut && agree+r.n-len(sc.replies) >= need {
			decided = false
		}
	}
	if !fast && !decided {
		return
	}
	// The quorum Q of lines 17-19. On the fast path, every reply. Otherwise,
	// if n − f replies of each shard (including its initial coordinator,
	// with §B.1) proposed t0, only those: t = t0 and the transaction takes
	// the medium path (§B.2). Otherwise every reply: the slow path.
	medium := !fast
	if medium {
		for _, s := range cs.shards {
			sc := cs.sh[s]
			agree := 0
			for p, rep := range sc.replies {
				if rep.Ts == id {
					agree++
				} else if cs.opt && p == sc.pc {
					medium = false
				}
			}
			if agree < r.n-r.f {
				medium = false
			}
		}
	}
	t := id
	for _, s := range cs.shards {
		sc := cs.sh[s]
		sets := make([][]TxnId, 0, len(sc.replies))
		for _, rep := range sc.replies {
			if medium && rep.Ts != id {
				continue
			}
			sets = append(sets, rep.Deps)
			t = maxTs(t, rep.Ts) // line 18
		}
		sc.deps = union(sets...) // line 19
	}
	if fast {
		if !cs.opt { // line 21
			r.commit(id, cs, FAST)
			return
		}
		cs.phase = cFastAccept // line 22
		for _, s := range cs.shards {
			sc := cs.sh[s]
			r.send(sc.pc, r.fastAcceptRPC, &FastAccept{Id: id, Deps: sc.deps})
		}
		return
	}
	cs.phase = cAccept // line 23
	cs.ts = t
	for _, s := range cs.shards {
		sc := cs.sh[s]
		acc := &Accept{Id: id, Ts: t, Shards: cs.mask, Cmds: sc.cmds, Deps: sc.deps}
		for _, p := range sc.replicas {
			r.send(p, r.acceptRPC, acc)
		}
	}
}

// handleFastAcceptOK: lines 28-30.
func (r *Replica) handleFastAcceptOK(m *FastAcceptOK) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != cFastAccept {
		return
	}
	cs.fastAcks++
	if cs.fastAcks == len(cs.shards) {
		r.commit(m.Id, cs, FAST)
	}
}

// handleAcceptOK: lines 37-40.
func (r *Replica) handleAcceptOK(m *AcceptOK) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != cAccept {
		return
	}
	sc := cs.sh[r.lay.ShardOfReplica(m.Replica)]
	if sc == nil {
		return
	}
	sc.accepts[m.Replica] = m.Deps
	for _, s := range cs.shards {
		if len(cs.sh[s].accepts) < r.n-r.f {
			return
		}
	}
	for _, s := range cs.shards {
		sc := cs.sh[s]
		sets := make([][]TxnId, 0, len(sc.accepts))
		for _, d := range sc.accepts {
			sets = append(sets, d)
		}
		if cs.ts == m.Id { // line 39: medium path
			sc.depsPlus = union(sets...)
		} else { // line 40: slow path
			sc.deps = union(append(sets, sc.deps)...)
		}
	}
	if cs.ts == m.Id {
		r.commit(m.Id, cs, MEDIUM)
	} else {
		r.commit(m.Id, cs, SLOW)
	}
}

// commit sends Commit (and Stable, on the fast and medium paths) to the
// replicas of the transaction (lines 21, 30, 39, 40).
func (r *Replica) commit(id TxnId, cs *coordState, path uint8) {
	ts := id
	if path == SLOW {
		ts = cs.ts
	}
	cs.ts = ts
	for _, s := range cs.shards {
		sc := cs.sh[s]
		cm := &Commit{Id: id, Ts: ts, Shards: cs.mask, Path: path, Stable: boolByte(path != SLOW),
			OneShot: boolByte(cs.oneShot), Cmds: sc.cmds, Deps: sc.deps, DepsPlus: sc.depsPlus}
		for _, p := range sc.replicas {
			r.send(p, r.commitRPC, cm)
		}
	}
	switch path {
	case FAST:
		r.fast++
	case MEDIUM:
		r.medium++
	default:
		r.slow++
	}
	if n := r.fast + r.medium + r.slow; n%1000 == 0 {
		r.Printf("accord: %d fast, %d medium, %d slow paths", r.fast, r.medium, r.slow)
	}
	if path == SLOW {
		cs.phase = cCommit
		return
	}
	r.startReads(id, cs)
}

// handleCommitOK: lines 50-52.
func (r *Replica) handleCommitOK(m *CommitOK) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != cCommit {
		return
	}
	sc := cs.sh[r.lay.ShardOfReplica(m.Replica)]
	if sc == nil {
		return
	}
	sc.commitOKs[m.Replica] = true
	for _, s := range cs.shards {
		if len(cs.sh[s].commitOKs) < r.n-r.f {
			return
		}
	}
	st := &Stable{Id: m.Id}
	for _, s := range cs.shards {
		for _, p := range cs.sh[s].replicas {
			r.send(p, r.stableRPC, st)
		}
	}
	r.startReads(m.Id, cs)
}

// startReads: lines 100-103. A shard whose commands read nothing needs no Read.
// The coordinator's Reads ask to be told if they must wait (backlog.go). Those
// of a one-shot transaction return the results of the shard (oneshot.go).
func (r *Replica) startReads(id TxnId, cs *coordState) {
	cs.phase = cRead
	notify := boolByte(r.backlog != BacklogOff && cs.execFor < 0 && !cs.oneShot)
	for _, s := range cs.shards {
		sc := cs.sh[s]
		if sc.read {
			continue // read by the coordinator (backlog.go)
		}
		needs := false
		for _, c := range sc.cmds {
			if state.NeedsRead(c.Op) {
				needs = true
			}
		}
		if !needs {
			sc.read = true
			cs.reads++
			continue
		}
		r.send(r.nearestOf(s), r.readRPC, &Read{Id: id, From: r.Id, Notify: notify})
	}
	if cs.reads == len(cs.shards) {
		r.readsDone(id, cs)
	}
}

// readsDone: every shard answered the coordinator's Reads.
func (r *Replica) readsDone(id TxnId, cs *coordState) {
	if cs.oneShot {
		r.finishOneShot(id, cs)
	} else {
		r.finish(id, cs)
	}
}

func (r *Replica) handleReadOK(m *ReadOK) {
	cs := r.coords[m.Id]
	if cs == nil {
		cs = r.execs[m.Id]
	}
	if cs == nil || cs.phase != cRead {
		return
	}
	sc := cs.sh[int(m.Shard)]
	if sc == nil || sc.read {
		return
	}
	sc.read = true
	sc.vals = m.Vals
	cs.reads++
	if cs.reads == len(cs.shards) {
		r.readsDone(m.Id, cs)
		return
	}
	if !cs.oneShot {
		r.maybeDelegate(m.Id, cs)
	}
}

// finish executes the transaction on the values read, answers the client (or
// the coordinator, for a delegated transaction) and sends the writes to the
// replicas (lines 104-106).
func (r *Replica) finish(id TxnId, cs *coordState) {
	view := make(map[state.Key]KV)
	for _, s := range cs.shards {
		for _, kv := range cs.sh[s].vals {
			view[kv.K] = kv
		}
	}
	// the commands and the guard, on the values read (oneshot.go)
	vals, written := evaluate(cs.cmds, view)
	if cs.execFor >= 0 { // backlog.go
		r.send(cs.execFor, r.resultRPC, &Result{Id: id, V: replyValue(cs, vals)})
		delete(r.execs, id)
	} else {
		r.reply(cs, vals) // line 105
	}
	for _, s := range cs.shards {
		sc := cs.sh[s]
		var ws []KV
		for _, a := range accessOf(sc.cmds) {
			if written[a.k] {
				ws = append(ws, view[a.k])
			}
		}
		ap := &Apply{Id: id, Writes: ws}
		for _, p := range sc.replicas { // line 106
			r.send(p, r.applyRPC, ap)
		}
	}
	cs.phase = cApply
	r.maybeForget(id, cs)
}

// handleApplied: with a delegated transaction, Applied may arrive before the
// Result.
func (r *Replica) handleApplied(m *Applied) {
	cs := r.coords[m.Id]
	if cs == nil || cs.applied == nil {
		return
	}
	cs.applied[m.Replica] = true
	r.maybeForget(m.Id, cs)
}

// maybeForget forgets a transaction once it is executed and every replica
// applied it.
func (r *Replica) maybeForget(id TxnId, cs *coordState) {
	if cs.execFor < 0 && cs.phase == cApply && len(cs.applied) == cs.total {
		delete(r.coords, id)
		r.forget = append(r.forget, id)
	}
}

// replyValue is the value returned to the client of a transaction.
func replyValue(cs *coordState, vals []state.Value) state.Value {
	var v state.Value
	if cs.txn {
		v = state.EncodeValues(vals)
	} else if len(vals) > 0 {
		v = vals[0]
	}
	if v == nil {
		v = state.NIL()
	}
	return v
}

// reply answers the client of a transaction.
func (r *Replica) reply(cs *coordState, vals []state.Value) {
	r.sendReply(cs, replyValue(cs, vals))
}

func (r *Replica) sendReply(cs *coordState, v state.Value) {
	r.replies <- clientReply{&defs.ProposeReplyTS{
		OK:        defs.TRUE,
		CommandId: cs.client.CommandId,
		Value:     v,
		Timestamp: cs.client.Timestamp,
	}, cs.client.Reply}
}

// ---- replica side ----

// handlePreAccept: lines 9-15, once the PreAccept is due (deadline.go).
func (r *Replica) handlePreAccept(m *PreAccept) {
	r.observe(m.Id)
	if r.holdPreAccept(m) {
		return
	}
	r.preAccept(m)
}

func (r *Replica) preAccept(m *PreAccept) {
	x := r.get(m.Id)
	if x.phase != INITIAL {
		return // a later phase already reached this replica
	}
	r.record(x, m.Shards, m.Cmds) // line 13
	// line 11: above every conflicting transaction, and no lower than t0
	var hi Ts
	r.conflicting(x.acc, x, func(y *txn) { hi = maxTs(hi, y.ts) })
	fts, _ := r.forgottenMax(x.acc)
	hi = maxTs(hi, fts)
	x.ts = m.Id
	if !hi.Less(m.Id) {
		x.ts = r.uniqueAtLeast(hi.T + 1)
	}
	d := r.depsBelow(x, m.Id) // line 12
	x.coordFast = m.CoordFast == 1
	if m.Opt == 1 {
		x.deps = m.D0 // line 14
	}
	x.phase = PREACCEPTED
	r.send(m.Id.R, r.preAcceptOKRPC, &PreAcceptOK{Id: m.Id, Replica: r.Id, Ts: x.ts, CoordFast: m.CoordFast, Deps: d})
}

// handleFastAccept: lines 24-27.
func (r *Replica) handleFastAccept(m *FastAccept) {
	if x := r.txns[m.Id]; x != nil && x.phase == PREACCEPTED {
		x.ts, x.deps, x.phase = m.Id, m.Deps, FASTACCEPTED
	}
	r.send(m.Id.R, r.fastAcceptOKRPC, &FastAcceptOK{Id: m.Id, Replica: r.Id})
}

// handleAccept: lines 31-36. A replica that has not seen the PreAccept
// accepts as well: the message carries the commands of its shard.
func (r *Replica) handleAccept(m *Accept) {
	r.observe(m.Ts)
	x := r.get(m.Id)
	if x.phase >= COMMITTED {
		return
	}
	r.record(x, m.Shards, m.Cmds)
	x.ts, x.deps, x.phase = m.Ts, m.Deps, ACCEPTED
	r.send(m.Id.R, r.acceptOKRPC, &AcceptOK{Id: m.Id, Replica: r.Id, Ballot: m.Ballot, Deps: r.depsBelow(x, x.ts)})
}

// handleCommit: lines 41-46 (and 47-49 when the Stable message is included).
func (r *Replica) handleCommit(m *Commit) {
	r.observe(m.Ts)
	x := r.get(m.Id)
	if x.phase >= COMMITTED {
		return
	}
	r.record(x, m.Shards, m.Cmds)
	x.ts, x.deps, x.depsPlus = m.Ts, m.Deps, m.DepsPlus
	x.oneShot = m.OneShot == 1
	x.phase = COMMITTED
	if m.Stable == 1 || x.stableEarly {
		x.phase = STABLE
	}
	if m.Path == SLOW {
		r.send(m.Id.R, r.commitOKRPC, &CommitOK{Id: m.Id, Replica: r.Id, Ballot: m.Ballot})
	}
	r.wake(x) // its timestamp is now known
	if x.phase == STABLE {
		r.ready = append(r.ready, x)
	}
}

// handleStable: lines 47-49.
func (r *Replica) handleStable(m *Stable) {
	x := r.get(m.Id)
	switch x.phase {
	case STABLE:
	case COMMITTED:
		x.phase = STABLE
		r.ready = append(r.ready, x)
	default:
		x.stableEarly = true
	}
}

// handleRead: lines 107-109 (answered by progress, once possible; at once
// for a one-shot transaction already executed here).
func (r *Replica) handleRead(m *Read) {
	x := r.get(m.Id)
	if x.executed && x.oneShot {
		r.send(m.From, r.readOKRPC, &ReadOK{Id: x.id, Shard: int32(r.shard), Vals: x.results})
		return
	}
	if x.readAt.IsZero() {
		x.readAt = time.Now()
	}
	x.readers = append(x.readers, m.From)
	if m.Notify == 1 {
		x.notify = append(x.notify, m.From)
	}
	r.ready = append(r.ready, x)
}

// handleApply: lines 110-113 (applied by progress, once possible).
func (r *Replica) handleApply(m *Apply) {
	x := r.get(m.Id)
	if x.executed {
		return
	}
	x.apply = m
	r.ready = append(r.ready, x)
}

// ---- execution ----

// blocker returns a transaction that x must wait for before it is read or
// applied here (lines 108 and 111): a dependency not yet committed here, or
// committed with a lower timestamp and not yet executed. All the dependencies
// of x were computed by replicas of this shard, so this replica receives the
// Commit of each of them, unless it was already forgotten.
func (r *Replica) blocker(x *txn) *txn {
	nd := len(x.deps)
	for x.next < nd+len(x.depsPlus) {
		var d TxnId
		if x.next < nd {
			d = x.deps[x.next]
		} else {
			d = x.depsPlus[x.next-nd]
		}
		if d != x.id && !r.forgotten(d) {
			y := r.get(d)
			if y.phase < COMMITTED {
				if len(x.readers) > 0 {
					x.blockedUncommitted = true
				}
				return y
			}
			if y.ts.Less(x.ts) && !y.executed {
				if len(x.readers) > 0 {
					x.blockedUnexecuted = true
				}
				return y
			}
		}
		x.next++
	}
	return nil
}

// progress answers the Reads of a stable transaction and applies it, once it
// does not need to wait for any of its dependencies.
func (r *Replica) progress(x *txn) {
	if x.executed {
		return
	}
	if x.phase != STABLE || x.waitingOn != nil {
		r.notifyWait(x)
		return
	}
	if b := r.blocker(x); b != nil {
		x.waitingOn = b
		b.waiters = append(b.waiters, x)
		r.notifyWait(x)
		return
	}
	x.notify = nil
	if x.oneShot {
		r.execOneShot(x)
		return
	}
	if len(x.readers) > 0 {
		r.rd.note(x)
	}
	for _, from := range x.readers {
		var vals []KV
		for _, a := range accessOf(x.cmds) {
			if readsKey(x.cmds, a.k) {
				v, ok := r.store[a.k]
				vals = append(vals, KV{a.k, v, ok})
			}
		}
		r.send(from, r.readOKRPC, &ReadOK{Id: x.id, Shard: int32(r.shard), Vals: vals})
	}
	x.readers = nil
	if x.apply == nil {
		return
	}
	for _, w := range x.apply.Writes {
		if w.Present {
			r.store[w.K] = w.V
		} else {
			delete(r.store, w.K)
		}
	}
	x.executed = true
	r.executed++
	if execHook != nil {
		execHook(r.Id, x.id, x.ts, x.cmds, x.apply.Writes)
	}
	x.apply = nil
	r.send(x.id.R, r.appliedRPC, &Applied{Id: x.id, Replica: r.Id})
	r.wake(x)
}

func readsKey(cmds []state.Command, k state.Key) bool {
	for _, c := range cmds {
		if c.K == k && state.NeedsRead(c.Op) {
			return true
		}
	}
	return false
}

// wake re-examines the transactions waiting for x.
func (r *Replica) wake(x *txn) {
	for _, w := range x.waiters {
		w.waitingOn = nil
		r.ready = append(r.ready, w)
	}
	x.waiters = nil
}

// ---- forgetting ----

// handleForget removes transactions executed by every replica of their shards.
func (r *Replica) handleForget(m *Forget) {
	for _, id := range m.Ids {
		x := r.txns[id]
		if x == nil || !x.executed {
			continue
		}
		r.unrecord(x)
		delete(r.txns, id)
		r.live.Add(-1)
		r.gone[0][id] = struct{}{}
	}
}

// ---- timers ----

func (r *Replica) onTick() {
	r.ticks++
	if len(r.held) > 0 {
		r.releaseHeld() // in case a wake-up was lost
	}
	// every 10 s, the share of the time the event loop was busy (it runs on
	// one core: near 100%, it limits the throughput)
	if el := time.Since(r.lastReport); el >= 10*time.Second {
		r.Printf("accord: event loop busy %.0f%%, %d transactions live, %d coordinated%s",
			100*r.busy.Seconds()/el.Seconds(), len(r.txns), len(r.coords), r.deadlineReport()+r.rd.report()+r.backlogReport()+r.oneShotReport())
		r.busy, r.lastReport = 0, time.Now()
	}
	if len(r.forget) > 0 {
		f := &Forget{Ids: r.forget}
		r.forget = nil
		for p := int32(0); p < int32(r.N); p++ {
			r.send(p, r.forgetRPC, f)
		}
	}
	if r.ticks%tombstoneTicks == 0 {
		r.gone[1] = r.gone[0]
		r.gone[0] = make(map[TxnId]struct{})
	}
	if r.ticks%10 != 0 {
		return
	}
	now := time.Now()
	for id, cs := range r.coords {
		if cs.phase != cPreAccept || cs.timedOut || now.Sub(cs.start) < fastTimeout {
			continue
		}
		cs.timedOut = true
		r.checkPreAccepted(id, cs)
	}
}
