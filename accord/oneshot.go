package accord

// Execution of one-shot transactions by every replica (not in the paper; the
// Java implementation executes at the replicas only the transactions that
// write a single key).
//
// A transaction is one-shot when each of its shards can compute its part from
// its own data. Every command computes its result and its write from its own
// key, so only a guard (state.GUARD) over the keys of several shards makes the
// writes of a shard depend on reads of another. The coordinator decides it
// when the transaction arrives, and says so in the Commit messages; a guard
// over a single shard goes to the replicas of that shard with its commands.
//
// Each replica of a shard executes the part of a one-shot transaction on that
// shard, once the transaction is stable and the conflicting transactions with
// a lower timestamp are executed there (when it would answer a Read on the
// coordinator path), and tells the coordinator (Applied). No Apply is sent,
// and no value crosses shards: the chain of a hot key runs at every replica,
// without a wide-area delay between two transactions.
//
//   - Barrier (accordOneShot=sync, as the MStable messages of Tempo's
//     multi-partition protocol): a replica ready to execute a transaction
//     tells the replica at the same position in each other shard of the
//     transaction (Ready), and executes it once it heard from all of them. On
//     AWS the position of a replica in its shard is its data centre, so this
//     costs a delay within the data centre.
//   - Without the barrier (nosync), a replica executes a transaction as soon
//     as it is ready. Accord does not need the barrier: a transaction is
//     stable only once its timestamp is agreed by a quorum of every shard, so
//     a conflicting transaction that starts later is ordered after it in
//     every shard. On the coordinator path too, Apply may reach one shard long
//     before another.
//   - The coordinator reads the results rather than the values: it sends its
//     Reads as before, to the nearest replica of each shard whose commands
//     read, which answers once it executed the transaction.
//
// Every replica of a shard executes the transactions of a key in timestamp
// order from the same state, so all compute the writes that the coordinator
// would have computed on the values read from one of them. The transactions
// that are not one-shot keep the coordinator path (Figure 12, and backlog.go),
// and both kinds interleave: a replica executes a transaction, or answers its
// Reads, once the conflicting transactions with lower timestamps are executed
// there, whichever path executes them.

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/imdea-software/swiftpaxos/state"
)

// Execution of one-shot transactions (the accordOneShot option).
const (
	// by their coordinator, as any transaction (Figure 12)
	OneShotOff = iota
	// by every replica, after a barrier across the shards
	OneShotSync
	// by every replica, without a barrier
	OneShotNoSync
)

// ParseOneShot reads the value of the accordOneShot option: sync (the
// default), nosync or off (as the Java implementation).
func ParseOneShot(s string) (int, error) {
	switch strings.ToLower(s) {
	case "off", "none":
		return OneShotOff, nil
	case "", "sync", "on":
		return OneShotSync, nil
	case "nosync":
		return OneShotNoSync, nil
	}
	return 0, fmt.Errorf("accordOneShot: %q is not one of off, sync, nosync", s)
}

// oneShotOf tells whether a transaction on the given number of shards is
// one-shot, and returns its guards (to send with the commands of its shard).
func oneShotOf(cmds []state.Command, shards int) (bool, []state.Command) {
	var guards []state.Command
	for _, c := range cmds {
		if c.Op == state.GUARD {
			guards = append(guards, c)
		}
	}
	return len(guards) == 0 || shards == 1, guards
}

// evaluate computes the results of a transaction's commands on a view of its
// keys (their values before the transaction), and updates the view with the
// writes, unless a guard does not hold (then each INCR returns its counter).
// It returns the results and the keys written.
func evaluate(cmds []state.Command, view map[state.Key]KV) ([]state.Value, map[state.Key]bool) {
	ok := true
	for _, c := range cmds {
		if c.Op != state.GUARD {
			continue
		}
		var sum int64
		counted := make(map[state.Key]bool)
		for _, d := range cmds {
			if d.Op == state.INCR && !counted[d.K] {
				counted[d.K] = true
				sum += state.Counter(view[d.K].V, view[d.K].Present, string(c.V))
			}
		}
		ok = ok && sum >= 0
	}
	vals := make([]state.Value, len(cmds))
	written := make(map[state.Key]bool)
	for i, c := range cmds {
		vals[i] = state.NIL()
		if !state.HasKey(c.Op) {
			continue
		}
		cur := view[c.K]
		nv, np, res := c.Eval(cur.V, cur.Present)
		if !ok && state.IsWrite(c.Op) {
			if c.Op == state.INCR {
				col, _ := state.IncrColumn(c.V)
				res = state.Value(strconv.FormatInt(state.Counter(cur.V, cur.Present, col), 10))
			}
			vals[i] = res
			continue
		}
		vals[i] = res
		if state.IsWrite(c.Op) {
			view[c.K] = KV{c.K, nv, np}
			written[c.K] = true
		}
	}
	return vals, written
}

// partner returns the replica at the same position as this one in shard s.
func (r *Replica) partner(s int) int32 {
	return int32(s*r.n + int(r.Id) - r.shard*r.n)
}

// execOneShot executes the part of a one-shot transaction on this replica's
// shard, which is stable and ready here, once the barrier is passed.
func (r *Replica) execOneShot(x *txn) {
	if r.oneShot == OneShotSync {
		if !x.readySent {
			x.readySent = true
			x.readyAt = time.Now()
			m := &Ready{Id: x.id, Shard: int32(r.shard)}
			for s := 0; s < r.lay.NumShards(); s++ {
				if s != r.shard && x.shards&(1<<uint(s)) != 0 {
					r.send(r.partner(s), r.readyRPC, m)
				}
			}
		}
		if x.shards&^x.syncs&^(1<<uint(r.shard)) != 0 {
			return // handleReady resumes it
		}
		w := time.Since(x.readyAt)
		r.os.barrier += w
		r.os.barrierTotal += w
	}
	view := make(map[state.Key]KV, len(x.acc))
	for _, a := range x.acc {
		v, ok := r.store[a.k]
		view[a.k] = KV{a.k, v, ok}
	}
	vals, written := evaluate(x.cmds, view)
	var ws []KV
	for _, a := range x.acc {
		if w := view[a.k]; written[a.k] {
			ws = append(ws, w)
			if w.Present {
				r.store[w.K] = w.V
			} else {
				delete(r.store, w.K)
			}
		}
	}
	// the results of the shard's commands, kept for a Read that comes later
	for i, c := range x.cmds {
		if state.HasKey(c.Op) {
			x.results = append(x.results, KV{c.K, vals[i], true})
		}
	}
	if len(x.readers) > 0 {
		r.rd.note(x)
	}
	for _, from := range x.readers {
		r.send(from, r.readOKRPC, &ReadOK{Id: x.id, Shard: int32(r.shard), Vals: x.results})
	}
	x.readers = nil
	x.executed = true
	r.executed++
	r.os.executed++
	r.os.total++
	if execHook != nil {
		execHook(r.Id, x.id, x.ts, x.cmds, ws)
	}
	r.send(x.id.R, r.appliedRPC, &Applied{Id: x.id, Replica: r.Id})
	r.wake(x)
}

// handleReady: the replica at this one's position in another shard is ready
// to execute a one-shot transaction (the barrier). It cannot have executed
// the transaction without this replica's Ready, so the transaction is not
// forgotten here.
func (r *Replica) handleReady(m *Ready) {
	x := r.get(m.Id)
	x.syncs |= 1 << uint(m.Shard)
	if x.readySent {
		r.ready = append(r.ready, x)
	}
}

// finishOneShot answers the client of a one-shot transaction with the results
// read from each shard (NIL on a shard whose commands do not read).
func (r *Replica) finishOneShot(id TxnId, cs *coordState) {
	vals := make([]state.Value, len(cs.cmds))
	next := make(map[int]int, len(cs.shards))
	for i, c := range cs.cmds {
		vals[i] = state.NIL()
		if !state.HasKey(c.Op) {
			continue
		}
		s := r.lay.ShardOfKey(c.K)
		if sc := cs.sh[s]; next[s] < len(sc.vals) {
			vals[i] = sc.vals[next[s]].V
		}
		next[s]++
	}
	r.reply(cs, vals)
	cs.phase = cApply
	r.maybeForget(id, cs)
}

// oneShotStats: transactions coordinated as one-shot, executed here, and the
// time spent at the barrier, since the last report.
type oneShotStats struct {
	coordinated, executed int
	barrier               time.Duration
	// since the start (read by the tests)
	total        int
	barrierTotal time.Duration
}

func (r *Replica) oneShotReport() string {
	if r.oneShot == OneShotOff {
		return ""
	}
	s := fmt.Sprintf(", one-shot: %d coordinated, %d executed", r.os.coordinated, r.os.executed)
	if r.oneShot == OneShotSync && r.os.executed > 0 {
		s += fmt.Sprintf(" (barrier %.1f ms on average)", r.os.barrier.Seconds()*1e3/float64(r.os.executed))
	}
	r.os.coordinated, r.os.executed, r.os.barrier = 0, 0, 0
	return s
}
