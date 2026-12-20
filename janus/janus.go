// Package janus implements the Janus protocol (Mu et al., OSDI'16) for
// one-shot transactions over a sharded, replicated store.
//
// Each shard is replicated by a group of replicas (see Layout). A client sends
// a transaction to a replica, which hosts the coordinator of the transaction (the paper's coordinator, co-located with the
// closest server). The coordinator follows the failure-free path of the paper
// (Algorithms 1-5):
//
//   - PreAccept: sent to every replica of every shard the transaction touches.
//     Each replica records the transaction and answers with the conflicting
//     transactions it has already seen (dependencies).
//   - Fast path: if every replica of every shard (the fast quorum of Janus)
//     answers with identical dependencies, the coordinator commits with the
//     union of the dependencies.
//   - Slow path: otherwise, once a majority of each shard answered, the union
//     is sent with Accept (ballot 0) to every replica of every shard, and
//     committed once a majority of each shard accepted.
//   - Execution: a replica executes its part of a transaction once the
//     transaction and all its ancestors are committed. Strongly connected
//     components of the dependency graph are executed in a deterministic
//     order (transaction id). The dependencies of an ancestor that does not
//     touch the replica's shard are obtained with an Inquire to the nearest
//     replica that the ancestor involves, answered once it committed there.
//     Every replica returns its results to the coordinator, which answers the
//     client with the first results of each shard.
//
// Clients use the standard client protocol (defs.Propose). A transaction is a
// TXN command, which encodes a list of single-key commands (state.EncodeTxn),
// and its reply carries their results (state.EncodeValues). Any other command
// is executed as a transaction of a single command.
//
// Differences with the original EPaxos code base (epaxos/): dependencies are
// explicit sets of transactions (a replica never sees all the instances of
// other coordinators), quorums are computed per shard, and a transaction may
// span several shards.
//
// Limitations: recovery of a failed coordinator is not implemented (see
// README). Replicas keep the dependency graph of past transactions in memory.
package janus

import (
	"encoding/binary"
	"sort"
	"sync/atomic"
	"time"

	"github.com/imdea-software/swiftpaxos/config"
	"github.com/imdea-software/swiftpaxos/dlog"
	"github.com/imdea-software/swiftpaxos/replica"
	"github.com/imdea-software/swiftpaxos/replica/defs"
	fastrpc "github.com/imdea-software/swiftpaxos/rpc"
	"github.com/imdea-software/swiftpaxos/state"
)

const (
	NONE int8 = iota
	PREACCEPTED
	ACCEPTED
	COMMITTED
)

const (
	tickPeriod = 50 * time.Millisecond
	// a coordinator that has not heard from every replica of the shards of a
	// transaction after this delay gives up the fast path and settles for a
	// majority of each shard (slow path)
	fastTimeout = 2 * time.Second
	// every checkTicks ticks, all the pending transactions are retried (see
	// checkPending)
	checkTicks = 20
)

// Test hooks.
var (
	// called (from the replica event loop) for every executed transaction
	execHook func(rep int32, id TxnId, cmds []state.Command, vals [][]byte)
	// measure latencies to peers at startup, to pick the closest quorums
	closestPeers = true
	// called when a replica computes the dependencies of a PreAccept
	paHook func(rep int32, id TxnId, deps []Dep)
)

// Node is what a replica knows about a transaction.
type Node struct {
	Id       TxnId
	Shards   uint64
	Cmds     []state.Command
	Status   int8
	Deps     []Dep
	bal      int32
	vbal     int32
	local    bool // touches the shard of this replica
	recorded bool // registered in the per-key conflict structures
	done     bool // executed here (local) or ordered by an SCC computation (non-local)
	inquired bool // an Inquire was sent for this (non-local) transaction

	// tarjan
	gen, index, low int
	onStack         bool

	// incremental execution: a committed local transaction that cannot be
	// executed yet waits for the uncommitted transaction that blocks it, and
	// is retried when that one commits (see handleCommit and executeReady)
	blockedGen int   // the pass (gen) in which this node was found blocked
	blockedOn  *Node // the uncommitted transaction that blocked it then
	waitingOn  *Node // the transaction this one is registered with
	waiters    []*Node
}

// fent is an access to a key that later conflicting transactions must depend on.
type fent struct {
	dep   Dep
	write bool
}

// keyDeps is the frontier of a key: accesses not yet covered by a committed
// write. A write covers the accesses that appear in its final dependencies, so
// a later transaction conflicting with a covered access reaches it through the
// write (this pruning is not part of the paper, which keeps every conflicting
// transaction as a direct dependency).
type keyDeps struct {
	ents []fent
}

type scanRec struct {
	dep    Dep
	lo, hi state.Key
}

type shardState struct {
	replies map[int32][]Dep
	accepts map[int32]bool
}

type coordState struct {
	client   *defs.GPropose
	txn      bool // the client sent a TXN command (otherwise, a single command)
	cmds     []state.Command
	shards   []int
	sh       map[int]*shardState
	phase    int // 0: preaccept, 1: accept, 2: committed
	start    time.Time
	timedOut bool // the fast path was given up (see fastTimeout)
	results  map[int][][]byte
	final    []Dep
}

type Replica struct {
	*replica.Replica

	lay     Layout
	shard   int
	members []int32
	maj     int // majority of a shard (slow quorum)

	preAcceptChan, preAcceptReplyChan          chan fastrpc.Serializable
	acceptChan, acceptReplyChan, commitChan    chan fastrpc.Serializable
	inquireChan, execResultChan                chan fastrpc.Serializable
	preAcceptRPC, preAcceptReplyRPC, acceptRPC uint8
	acceptReplyRPC, commitRPC, inquireRPC      uint8
	execResultRPC                              uint8

	nodes   map[TxnId]*Node
	keys    map[state.Key]*keyDeps
	scans   []scanRec
	pending map[TxnId]*Node
	coords  map[TxnId]*coordState
	next    int32
	// replicas waiting for the commit of a transaction (Inquire)
	inquirers map[TxnId][]int32

	gen, idx int
	stack    []*Node
	// committed transactions to try to execute: newly committed local ones,
	// and those that were waiting for a transaction that just committed
	ready []*Node
	ticks int

	fastPaths, slowPaths int
	executed             int
	missed               atomic.Int64 // read by the tests
}

// New creates a Janus replica. shardSize is the number of replicas per shard
// (0 means that every replica replicates everything).
func New(alias string, id int, peerAddrList []string, shardSize int, conf *config.Config, logger *dlog.Logger) *Replica {
	lay := NewLayout(len(peerAddrList), shardSize)
	if lay.N%lay.ShardSize != 0 {
		logger.Fatal("janus: ", lay.N, " replicas cannot be split in shards of ", lay.ShardSize)
	}
	if lay.NumShards() > 64 {
		logger.Fatal("janus: at most 64 shards are supported")
	}
	mk := func() chan fastrpc.Serializable {
		return make(chan fastrpc.Serializable, defs.CHAN_BUFFER_SIZE)
	}
	r := &Replica{
		Replica: replica.New(alias, id, lay.F(), peerAddrList, true, true, false, conf, logger),

		lay:     lay,
		shard:   lay.ShardOfReplica(int32(id)),
		maj:     lay.Majority(),
		members: lay.Replicas(lay.ShardOfReplica(int32(id))),

		preAcceptChan: mk(), preAcceptReplyChan: mk(),
		acceptChan: mk(), acceptReplyChan: mk(), commitChan: mk(),
		inquireChan: mk(), execResultChan: mk(),

		nodes:   make(map[TxnId]*Node),
		keys:    make(map[state.Key]*keyDeps),
		pending: make(map[TxnId]*Node),
		coords:  make(map[TxnId]*coordState),

		inquirers: make(map[TxnId][]int32),
	}
	r.preAcceptRPC = r.RPC.Register(new(PreAccept), r.preAcceptChan)
	r.preAcceptReplyRPC = r.RPC.Register(new(PreAcceptReply), r.preAcceptReplyChan)
	r.acceptRPC = r.RPC.Register(new(Accept), r.acceptChan)
	r.acceptReplyRPC = r.RPC.Register(new(AcceptReply), r.acceptReplyChan)
	r.commitRPC = r.RPC.Register(new(Commit), r.commitChan)
	r.inquireRPC = r.RPC.Register(new(Inquire), r.inquireChan)
	r.execResultRPC = r.RPC.Register(new(ExecResult), r.execResultChan)

	go r.run()
	return r
}

func (r *Replica) run() {
	r.ConnectToPeers()
	if closestPeers {
		r.ComputeClosestPeers()
	}
	go r.WaitForClientConnections()

	tick := time.NewTicker(tickPeriod)
	for !r.Shutdown {
		select {
		case m := <-r.ProposeChan:
			r.handlePropose(m)
		case m := <-r.preAcceptChan:
			r.handlePreAccept(m.(*PreAccept))
		case m := <-r.preAcceptReplyChan:
			r.handlePreAcceptReply(m.(*PreAcceptReply))
		case m := <-r.acceptChan:
			r.handleAccept(m.(*Accept))
		case m := <-r.acceptReplyChan:
			r.handleAcceptReply(m.(*AcceptReply))
		case m := <-r.commitChan:
			r.handleCommit(m.(*Commit))
		case m := <-r.inquireChan:
			r.handleInquire(m.(*Inquire))
		case m := <-r.execResultChan:
			r.handleExecResult(m.(*ExecResult))
		case <-tick.C:
			r.onTick()
		}
		if len(r.ready) > 0 {
			r.executeReady()
		}
	}
}

// ---- helpers ----

func (r *Replica) node(id TxnId, shards uint64) *Node {
	n, ok := r.nodes[id]
	if !ok {
		n = &Node{Id: id, Shards: shards}
		r.nodes[id] = n
	}
	if n.Shards == 0 {
		n.Shards = shards
	}
	return n
}

func (r *Replica) inShard(c *state.Command, s int) bool {
	return c.Op == state.SCAN || r.lay.ShardOfKey(c.K) == s
}

func (r *Replica) localCmds(cmds []state.Command) []state.Command {
	res := make([]state.Command, 0, len(cmds))
	for i := range cmds {
		if r.inShard(&cmds[i], r.shard) {
			res = append(res, cmds[i])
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

func (r *Replica) touches(shards uint64) bool {
	return shards&(1<<uint(r.shard)) != 0
}

// nearest returns the closest other replica of one of the given shards, or -1.
func (r *Replica) nearest(shards uint64) int32 {
	for _, p := range r.PreferredPeerOrder {
		if p != r.Id && shards&(1<<uint(r.lay.ShardOfReplica(p))) != 0 {
			return p
		}
	}
	return -1
}

// sameReplies tells whether all the replies of a shard carry identical dependencies.
func sameReplies(replies map[int32][]Dep) bool {
	var first []Dep
	i := 0
	for _, ds := range replies {
		if i > 0 && !equalDeps(first, ds) {
			return false
		}
		first = ds
		i++
	}
	return true
}

func sortDeps(ds []Dep) {
	sort.Slice(ds, func(i, j int) bool { return ds[i].Id.less(ds[j].Id) })
}

func equalDeps(a, b []Dep) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Id != b[i].Id {
			return false
		}
	}
	return true
}

func unionDeps(sets ...[]Dep) []Dep {
	seen := make(map[TxnId]uint64)
	for _, s := range sets {
		for _, d := range s {
			if d.Shards != 0 || seen[d.Id] == 0 {
				seen[d.Id] = d.Shards
			}
		}
	}
	res := make([]Dep, 0, len(seen))
	for id, sh := range seen {
		res = append(res, Dep{id, sh})
	}
	sortDeps(res)
	return res
}

func scanRange(c *state.Command) (state.Key, state.Key) {
	return c.K, c.K + state.Key(binary.LittleEndian.Uint64(c.V))
}

// ---- conflicts ----

// computeDeps returns the transactions already recorded here that conflict
// with the given local operations.
func (r *Replica) computeDeps(id TxnId, local []state.Command) []Dep {
	set := make(map[TxnId]struct{})
	add := func(d *Dep) {
		if d.Id != id {
			set[d.Id] = struct{}{}
		}
	}
	for i := range local {
		c := &local[i]
		switch {
		case c.Op == state.SCAN: // reads the keys of its range
			lo, hi := scanRange(c)
			for k, kd := range r.keys {
				if k < lo || k > hi {
					continue
				}
				for j := range kd.ents {
					if kd.ents[j].write {
						add(&kd.ents[j].dep)
					}
				}
			}
		case state.IsWrite(c.Op):
			if kd := r.keys[c.K]; kd != nil {
				for j := range kd.ents {
					add(&kd.ents[j].dep)
				}
			}
			for j := range r.scans {
				if c.K >= r.scans[j].lo && c.K <= r.scans[j].hi {
					add(&r.scans[j].dep)
				}
			}
		default: // read
			if kd := r.keys[c.K]; kd != nil {
				for j := range kd.ents {
					if kd.ents[j].write {
						add(&kd.ents[j].dep)
					}
				}
			}
		}
	}
	deps := make([]Dep, 0, len(set))
	for d := range set {
		deps = append(deps, Dep{d, r.nodes[d].Shards})
	}
	sortDeps(deps)
	return deps
}

// record registers the local operations of a transaction in the frontier of
// their keys.
func (r *Replica) record(n *Node) {
	if n.recorded {
		return
	}
	n.recorded = true
	self := Dep{n.Id, n.Shards}
	for _, c := range r.localCmds(n.Cmds) {
		c := c
		if c.Op == state.SCAN {
			lo, hi := scanRange(&c)
			r.scans = append(r.scans, scanRec{self, lo, hi})
			continue
		}
		kd := r.keys[c.K]
		if kd == nil {
			kd = &keyDeps{}
			r.keys[c.K] = kd
		}
		kd.ents = append(kd.ents, fent{self, state.IsWrite(c.Op)})
	}
}

// cover removes from the frontiers of the keys written by the committed
// transaction n the accesses that appear in its (final) dependencies. A later
// transaction depending on n thus reaches them through n. To preserve this, n
// covers a key only if it is still in its frontier: two transactions of a
// cycle cannot cover each other.
func (r *Replica) cover(n *Node) {
	deps := make(map[TxnId]struct{}, len(n.Deps))
	for _, d := range n.Deps {
		deps[d.Id] = struct{}{}
	}
	for _, c := range r.localCmds(n.Cmds) {
		if !state.IsWrite(c.Op) {
			continue
		}
		kd := r.keys[c.K]
		present := false
		for _, e := range kd.ents {
			if e.dep.Id == n.Id {
				present = true
				break
			}
		}
		if !present {
			continue
		}
		keep := kd.ents[:0]
		for _, e := range kd.ents {
			if _, covered := deps[e.dep.Id]; !covered || e.dep.Id == n.Id {
				keep = append(keep, e)
			}
		}
		kd.ents = keep
	}
}

// ---- coordinator ----

// txnOf returns the commands of a client command: those of a TXN command (nil
// if it is malformed), or the command itself.
func txnOf(c *state.Command) (cmds []state.Command, txn bool) {
	switch c.Op {
	case state.NONE:
		return nil, false
	case state.TXN:
		cmds, err := state.DecodeTxn(c.V)
		if err != nil {
			return nil, true
		}
		for i := range cmds {
			// a GUARD (state/apply.go) makes writes depend on reads, which
			// a one-shot transaction cannot do
			if cmds[i].Op == state.NONE || cmds[i].Op >= state.TXN {
				return nil, true
			}
		}
		return cmds, true
	}
	return []state.Command{*c}, false
}

func (r *Replica) handlePropose(m *defs.GPropose) {
	cmds, txn := txnOf(&m.Command)
	cs := &coordState{
		client:  m,
		txn:     txn,
		cmds:    cmds,
		shards:  r.lay.ShardsOf(cmds),
		sh:      make(map[int]*shardState),
		start:   time.Now(),
		results: make(map[int][][]byte),
	}
	ss := cs.shards
	if len(ss) == 0 {
		r.reply(cs, make([][]byte, len(cmds)))
		return
	}
	id := TxnId{r.Id, r.next}
	r.next++
	r.coords[id] = cs
	mask := shardMask(ss)
	for _, s := range ss {
		cs.sh[s] = &shardState{
			replies: make(map[int32][]Dep),
			accepts: make(map[int32]bool),
		}
	}
	// Algorithm 1, line 3: PreAccept to all the participating servers
	for _, s := range ss {
		for _, p := range r.lay.Replicas(s) {
			r.sendPreAccept(id, cs, mask, p)
		}
	}
	r.checkPreAccepted(id, cs)
}

func (r *Replica) sendPreAccept(id TxnId, cs *coordState, mask uint64, p int32) {
	if p == r.Id {
		deps, _ := r.preAcceptLocal(id, mask, cs.cmds)
		cs.sh[r.shard].replies[r.Id] = deps
		return
	}
	r.SendMsg(p, r.preAcceptRPC, &PreAccept{Id: id, Shards: mask, Cmds: cs.cmds})
}

// checkPreAccepted implements Algorithm 1, lines 4-11. The fast quorum of a
// shard is all its replicas: the fast path is taken when every replica of every
// shard returned identical dependencies. Once this is excluded (some shard
// returned different dependencies, or fastTimeout expired), the coordinator
// goes to the Accept phase as soon as a majority of each shard answered.
func (r *Replica) checkPreAccepted(id TxnId, cs *coordState) {
	if cs.phase != 0 {
		return
	}
	fast := !cs.timedOut
	for _, s := range cs.shards {
		sh := cs.sh[s]
		if len(sh.replies) < r.maj {
			return
		}
		if !sameReplies(sh.replies) {
			fast = false
		}
	}
	if fast {
		for _, s := range cs.shards {
			if len(cs.sh[s].replies) < r.lay.FastQuorum() {
				return // the fast path is still possible
			}
		}
	}
	var sets [][]Dep
	for _, s := range cs.shards {
		for _, ds := range cs.sh[s].replies {
			sets = append(sets, ds)
		}
	}
	cs.final = unionDeps(sets...)
	if fast {
		r.fastPaths++
		r.commit(id, cs)
		return
	}
	// Algorithm 1, lines 14-16: Accept to all the participating servers
	r.slowPaths++
	cs.phase = 1
	mask := shardMask(cs.shards)
	for _, s := range cs.shards {
		sh := cs.sh[s]
		for _, p := range r.lay.Replicas(s) {
			if p == r.Id {
				if r.acceptLocal(id, 0, mask, cs.cmds, cs.final) {
					sh.accepts[p] = true
				}
				continue
			}
			r.SendMsg(p, r.acceptRPC, &Accept{Id: id, Ballot: 0, Shards: mask, Cmds: cs.cmds, Deps: cs.final})
		}
	}
	r.checkAccepted(id, cs)
}

// checkAccepted implements Algorithm 1, lines 17-18.
func (r *Replica) checkAccepted(id TxnId, cs *coordState) {
	if cs.phase != 1 {
		return
	}
	for _, s := range cs.shards {
		if len(cs.sh[s].accepts) < r.maj {
			return
		}
	}
	r.commit(id, cs)
}

func (r *Replica) commit(id TxnId, cs *coordState) {
	cs.phase = 2
	mask := shardMask(cs.shards)
	cm := &Commit{Id: id, Shards: mask, Cmds: cs.cmds, Deps: cs.final}
	local := false
	for _, s := range cs.shards {
		for _, p := range r.lay.Replicas(s) {
			if p == r.Id {
				local = true
				continue
			}
			r.SendMsg(p, r.commitRPC, cm)
		}
	}
	if local {
		r.handleCommit(cm)
	}
	if (r.fastPaths+r.slowPaths)%1000 == 0 {
		r.Printf("janus: %d fast, %d slow paths", r.fastPaths, r.slowPaths)
	}
}

func (r *Replica) handlePreAcceptReply(m *PreAcceptReply) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != 0 || m.OK == 0 {
		return
	}
	if sh := cs.sh[r.lay.ShardOfReplica(m.Replica)]; sh != nil {
		sh.replies[m.Replica] = m.Deps
		r.checkPreAccepted(m.Id, cs)
	}
}

func (r *Replica) handleAcceptReply(m *AcceptReply) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != 1 || m.OK == 0 {
		return
	}
	if sh := cs.sh[r.lay.ShardOfReplica(m.Replica)]; sh != nil {
		sh.accepts[m.Replica] = true
		r.checkAccepted(m.Id, cs)
	}
}

func (r *Replica) handleExecResult(m *ExecResult) {
	cs := r.coords[m.Id]
	if cs == nil {
		return
	}
	// every replica returns its results (Algorithm 4, line 57): use the
	// first ones received for each shard
	if _, ok := cs.results[int(m.Shard)]; ok {
		return
	}
	cs.results[int(m.Shard)] = m.Vals
	if len(cs.results) < len(cs.shards) {
		return
	}
	cmds := cs.cmds
	vals := make([][]byte, len(cmds))
	for i := range cmds {
		if cmds[i].Op == state.SCAN {
			for _, s := range cs.shards { // ascending shard order
				if v := cs.results[s]; i < len(v) {
					vals[i] = append(vals[i], v[i]...)
				}
			}
		} else if v := cs.results[r.lay.ShardOfKey(cmds[i].K)]; i < len(v) {
			vals[i] = v[i]
		}
	}
	delete(r.coords, m.Id)
	r.reply(cs, vals)
}

// reply answers the client of a transaction.
func (r *Replica) reply(cs *coordState, vals [][]byte) {
	var v state.Value
	if cs.txn {
		vs := make([]state.Value, len(vals))
		for i := range vals {
			vs[i] = vals[i]
		}
		v = state.EncodeValues(vs)
	} else if len(vals) > 0 {
		v = vals[0]
	}
	if v == nil {
		v = state.NIL()
	}
	r.ReplyProposeTS(&defs.ProposeReplyTS{
		OK:        defs.TRUE,
		CommandId: cs.client.CommandId,
		Value:     v,
		Timestamp: cs.client.Timestamp,
	}, cs.client.Reply, cs.client.Mutex)
}

// ---- replica side ----

func (r *Replica) preAcceptLocal(id TxnId, mask uint64, cmds []state.Command) ([]Dep, bool) {
	n := r.node(id, mask)
	n.Shards = mask
	if n.Status >= PREACCEPTED {
		return n.Deps, true
	}
	n.Cmds = cmds
	n.local = true
	n.Deps = r.computeDeps(id, r.localCmds(cmds))
	n.Status = PREACCEPTED
	if paHook != nil {
		paHook(r.Id, id, n.Deps)
	}
	r.record(n)
	r.registerDeps(n.Deps)
	return n.Deps, true
}

func (r *Replica) registerDeps(ds []Dep) {
	for _, d := range ds {
		r.node(d.Id, d.Shards)
	}
}

func (r *Replica) handlePreAccept(m *PreAccept) {
	deps, _ := r.preAcceptLocal(m.Id, m.Shards, m.Cmds)
	r.SendMsg(m.Id.R, r.preAcceptReplyRPC, &PreAcceptReply{Id: m.Id, Replica: r.Id, OK: 1, Deps: deps})
}

func (r *Replica) acceptLocal(id TxnId, ballot int32, mask uint64, cmds []state.Command, deps []Dep) bool {
	n := r.node(id, mask)
	n.Shards = mask
	if ballot < n.bal || n.Status == COMMITTED {
		return n.Status == COMMITTED
	}
	n.bal, n.vbal = ballot, ballot
	n.Cmds = cmds
	n.local = true
	n.Deps = deps
	n.Status = ACCEPTED
	r.record(n)
	r.registerDeps(deps)
	return true
}

func (r *Replica) handleAccept(m *Accept) {
	ok := uint8(0)
	if r.acceptLocal(m.Id, m.Ballot, m.Shards, m.Cmds, m.Deps) {
		ok = 1
	}
	r.SendMsg(m.Id.R, r.acceptReplyRPC, &AcceptReply{Id: m.Id, Replica: r.Id, Ballot: m.Ballot, OK: ok})
}

func (r *Replica) handleCommit(m *Commit) {
	n := r.node(m.Id, m.Shards)
	if n.Status == COMMITTED {
		return
	}
	n.Shards = m.Shards
	n.Cmds = m.Cmds
	n.Deps = m.Deps
	n.Status = COMMITTED
	n.local = r.touches(m.Shards)
	r.registerDeps(m.Deps)
	if n.local {
		r.record(n)
		r.cover(n)
		if !n.done {
			r.pending[n.Id] = n
			r.ready = append(r.ready, n)
		}
	}
	// the transactions that were waiting for n may be executable now
	for _, w := range n.waiters {
		w.waitingOn = nil
		if !w.done {
			r.ready = append(r.ready, w)
		}
	}
	n.waiters = nil
	for _, p := range r.inquirers[n.Id] {
		r.SendMsg(p, r.commitRPC, m)
	}
	delete(r.inquirers, n.Id)
}

// handleInquire answers with the dependencies of a transaction once it is
// committed here.
func (r *Replica) handleInquire(m *Inquire) {
	n := r.nodes[m.Id]
	if n == nil || n.Status != COMMITTED {
		r.inquirers[m.Id] = append(r.inquirers[m.Id], m.From)
		return
	}
	r.SendMsg(m.From, r.commitRPC, &Commit{Id: n.Id, Shards: n.Shards, Cmds: n.Cmds, Deps: n.Deps})
}

// ---- execution ----

// executeReady tries to execute the transactions of r.ready, and those they
// depend on. Instead of rescanning every pending transaction after each
// commit, a transaction that cannot be executed is registered with the
// uncommitted transaction that blocks it (wait), and comes back in r.ready
// when that one commits.
//
// A pass is a single run of Tarjan's algorithm with several roots: a node is
// visited at most once per pass. When the search from a root reaches an
// uncommitted transaction b, every node still on the stack reaches b (Tarjan's
// invariant), so it cannot be executed either: it is marked blocked (by b) for
// the rest of the pass, and a later search that reaches it stops there.
func (r *Replica) executeReady() {
	for len(r.ready) > 0 {
		q := r.ready
		r.ready = nil
		sort.Slice(q, func(i, j int) bool { return q[i].Id.less(q[j].Id) })
		r.gen++
		r.idx = 0
		for _, n := range q {
			if n.done || !n.local || n.Status != COMMITTED {
				continue
			}
			if n.gen == r.gen {
				// visited by an earlier search of this pass: either
				// executed (done) or blocked
				if n.blockedGen == r.gen {
					r.wait(n, n.blockedOn)
				}
				continue
			}
			r.stack = r.stack[:0]
			if b := r.strongConnect(n); b != nil {
				for _, x := range r.stack {
					x.onStack = false
					x.blockedGen, x.blockedOn = r.gen, b
					if x.local && x.Status == COMMITTED && !x.done {
						r.wait(x, b)
					}
				}
				r.stack = r.stack[:0]
			}
		}
	}
}

// wait registers the committed transaction x with the uncommitted transaction
// b that prevents its execution. Being registered with one uncommitted
// transaction is enough: when it commits, x is retried and, if still blocked,
// registered with the next one.
func (r *Replica) wait(x, b *Node) {
	if x.waitingOn != nil && x.waitingOn.Status != COMMITTED {
		return
	}
	x.waitingOn = b
	b.waiters = append(b.waiters, x)
}

// strongConnect is Tarjan's algorithm over the dependency graph. It returns
// the first uncommitted ancestor it finds (which it inquires, unless it
// involves this replica, which then waits for its Commit), or nil once v and
// its ancestors are executed.
func (r *Replica) strongConnect(v *Node) *Node {
	v.gen, v.index, v.low = r.gen, r.idx, r.idx
	r.idx++
	r.stack = append(r.stack, v)
	v.onStack = true

	for _, d := range v.Deps {
		w := r.node(d.Id, d.Shards)
		if w.done {
			continue
		}
		if w.Status != COMMITTED {
			r.inquire(w)
			return w
		}
		if w.gen != r.gen {
			if b := r.strongConnect(w); b != nil {
				return b
			}
			if w.low < v.low {
				v.low = w.low
			}
		} else if w.blockedGen == r.gen {
			// found blocked earlier in this pass
			return w.blockedOn
		} else if w.onStack && w.index < v.low {
			v.low = w.index
		}
	}

	if v.low == v.index {
		i := len(r.stack) - 1
		for r.stack[i] != v {
			i--
		}
		scc := append([]*Node(nil), r.stack[i:]...)
		r.stack = r.stack[:i]
		sort.Slice(scc, func(a, b int) bool { return scc[a].Id.less(scc[b].Id) })
		for _, n := range scc {
			n.onStack = false
			n.done = true
			delete(r.pending, n.Id)
		}
		for _, n := range scc {
			if n.local {
				r.execute(n)
			}
		}
	}
	return nil
}

func (r *Replica) execute(n *Node) {
	r.executed++
	vals := make([][]byte, len(n.Cmds))
	for i := range n.Cmds {
		if r.inShard(&n.Cmds[i], r.shard) {
			vals[i] = n.Cmds[i].Execute(r.State)
		}
	}
	if execHook != nil {
		execHook(r.Id, n.Id, n.Cmds, vals)
	}
	res := &ExecResult{Id: n.Id, Shard: int32(r.shard), Vals: vals}
	if n.Id.R == r.Id {
		r.handleExecResult(res)
	} else {
		r.SendMsg(n.Id.R, r.execResultRPC, res)
	}
}

// inquire asks the nearest replica involved in w for its dependencies
// (Algorithm 4, lines 44-45). If w involves this replica, its Commit will
// arrive anyway.
func (r *Replica) inquire(w *Node) {
	if w.inquired || w.Shards == 0 || r.touches(w.Shards) {
		return
	}
	if p := r.nearest(w.Shards); p >= 0 {
		w.inquired = true
		r.SendMsg(p, r.inquireRPC, &Inquire{Id: w.Id, From: r.Id})
	}
}

// ---- timers ----

func (r *Replica) onTick() {
	r.ticks++
	if r.ticks%checkTicks == 0 && len(r.pending) > 0 {
		r.checkPending()
	}
	now := time.Now()
	for id, cs := range r.coords {
		if cs.phase != 0 || cs.timedOut || now.Sub(cs.start) < fastTimeout {
			continue
		}
		// some replicas did not answer: settle for a majority (slow path)
		cs.timedOut = true
		r.checkPreAccepted(id, cs)
	}
}

// checkPending retries every pending transaction. Wake-ups (handleCommit)
// should leave nothing to do here: a transaction executed by this pass is
// counted and logged as missed.
func (r *Replica) checkPending() {
	before := r.executed
	for _, n := range r.pending {
		r.ready = append(r.ready, n)
	}
	r.executeReady()
	if d := r.executed - before; d > 0 {
		r.Printf("janus: %d transactions executed by the periodic check (%d in total)", d, r.missed.Add(int64(d)))
	}
}
