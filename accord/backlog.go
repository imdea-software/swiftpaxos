package accord

// Backlog execution, after the Java implementation (accord-core:
// local/cfk/ExecuteTxnBacklog, CoordinatorBacklogExecution.DESIGNATED; not in
// the paper).
//
// When each transaction is executed by its own coordinator (Figure 12), the
// transactions of a hot key form a chain across data centres: a transaction
// reads the key once the previous one's writes reached the replica it reads
// from, and these were sent by the previous coordinator, usually in another
// data centre. Each step of the chain costs a one-way delay between two data
// centres, which bounds the throughput of a hot key (DESIGN.md, "Backlog
// execution").
//
// Here, each key has a designated replica (a replica of its shard), and the
// transactions of a contended key are executed there, so that its chain stays
// in one data centre:
//
//   - The coordinator of a stable transaction reads from nearby replicas as
//     before (Read with Notify). A replica that must wait before answering
//     says so (ReadWait), naming the transaction's key with the most
//     transactions queued before it (not yet executed there), and their
//     number.
//   - Once every shard has answered or said it waits, if one has at least
//     backlogMinDepth transactions queued, the coordinator takes the smallest
//     such key and, unless the key's designated replica is nearby, sends it
//     the transaction (Delegate), with the values already read. Otherwise it
//     executes the transaction itself: behind a short queue, the round trip
//     to the designated replica would cost more than it saves.
//   - The designated replica reads the other shards from replicas near it,
//     computes the writes, sends Apply to every replica, and the reply to the
//     coordinator (Result), which answers the client.
//
// The designated replica executes a transaction as a coordinator does: once
// it is stable, on values read after its dependencies are executed. Every
// replica of a shard returns the same values for a transaction, so the
// guarantees do not change.

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/imdea-software/swiftpaxos/state"
)

// Designated replicas (the accordBacklog option).
const (
	// no backlog execution: every transaction is executed by its coordinator
	BacklogOff = -2
	// the designated replica of a key is chosen by hashing the key
	BacklogHash = -1
	// values >= 0: the replica at this position in every shard (on AWS, the
	// position of a replica in its shard is its data centre)
)

// a peer is nearby if its smallest round trip is below this
const nearbyRTT = 10 * time.Millisecond

// a coordinator delegates a transaction queued behind at least this many
// transactions on a key (a variable for the tests)
var backlogMinDepth = 2

// ParseBacklog reads the value of the accordBacklog option: off (or none),
// hash, or a position in the shards. The default (empty) is position 0, as
// the Java image (DESIGNATED, with follow and PRECEDENCE: where chains meet,
// they settle in the data centre of the lowest node id, as Cassandra gives no
// executionPreference).
func ParseBacklog(s string) (int, error) {
	switch strings.ToLower(s) {
	case "":
		return 0, nil
	case "off", "none":
		return BacklogOff, nil
	case "hash":
		return BacklogHash, nil
	}
	if p, err := strconv.Atoi(s); err == nil && p >= 0 {
		return p, nil
	}
	return 0, fmt.Errorf("accordBacklog: %q is not one of off, hash, or a position in the shards", s)
}

// designated returns the designated replica of a key.
func (r *Replica) designated(k state.Key) int32 {
	reps := r.lay.Replicas(r.lay.ShardOfKey(k))
	if r.backlog >= 0 {
		return reps[r.backlog]
	}
	// splitmix64: the shard of a key is its value modulo the number of shards
	z := uint64(k) + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z ^= z >> 31
	return reps[z%uint64(len(reps))]
}

// nearby tells if a replica is this one, or one whose smallest round trip
// measured at start-up is below nearbyRTT.
func (r *Replica) nearby(p int32) bool {
	if p == r.Id {
		return true
	}
	return r.rtt != nil && r.rtt[p] > 0 && time.Duration(r.rtt[p]) < nearbyRTT
}

// queue returns the key of x with the most conflicting transactions queued
// before x here (committed with a lower timestamp, or not committed and with
// a lower initial timestamp, and not executed), and their number; the
// smallest key if several.
func (r *Replica) queue(x *txn) (state.Key, int) {
	var best state.Key
	most := -1
	for _, a := range x.acc {
		n := 0
		if ks := r.keys[a.k]; ks != nil {
			for _, e := range ks.ents {
				y := e.x
				if y == x || y.dead || y.executed || !(a.write || e.write) {
					continue
				}
				if y.phase >= COMMITTED && y.ts.Less(x.ts) || y.phase < COMMITTED && y.id.Less(x.ts) {
					n++
				}
			}
		}
		if n > most || (n == most && a.k < best) {
			best, most = a.k, n
		}
	}
	return best, most
}

// notifyWait tells the readers that asked for it that x must wait here.
func (r *Replica) notifyWait(x *txn) {
	if len(x.notify) == 0 {
		return
	}
	k, n := r.queue(x)
	m := &ReadWait{Id: x.id, Shard: int32(r.shard), Key: k, Depth: int32(n)}
	for _, p := range x.notify {
		r.send(p, r.readWaitRPC, m)
	}
	x.notify = nil
}

// handleReadWait: a replica the coordinator reads from must wait.
func (r *Replica) handleReadWait(m *ReadWait) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != cRead || cs.decided {
		return
	}
	sc := cs.sh[int(m.Shard)]
	if sc == nil || sc.read || sc.waited {
		return
	}
	sc.waited, sc.waitKey, sc.waitDepth = true, m.Key, int(m.Depth)
	r.maybeDelegate(m.Id, cs)
}

// maybeDelegate decides, once every shard answered the coordinator's reads
// or said it waits, whether to delegate the transaction.
func (r *Replica) maybeDelegate(id TxnId, cs *coordState) {
	if cs.decided || cs.execFor >= 0 || r.backlog == BacklogOff {
		return
	}
	var key state.Key
	waits := false
	for _, s := range cs.shards {
		sc := cs.sh[s]
		switch {
		case sc.read:
		case sc.waited:
			if sc.waitDepth >= backlogMinDepth && (!waits || sc.waitKey < key) {
				key = sc.waitKey
				waits = true
			}
		default:
			return // not answered yet
		}
	}
	cs.decided = true
	if !waits {
		return
	}
	to := r.designated(key)
	if r.nearby(to) {
		return
	}
	d := &Delegate{Id: id, Shards: cs.mask, Txn: boolByte(cs.txn), Cmds: cs.cmds}
	for _, s := range cs.shards {
		if sc := cs.sh[s]; sc.read {
			d.ReadMask |= 1 << uint(s)
			d.Vals = append(d.Vals, sc.vals...)
		}
	}
	cs.phase = cDelegated
	r.delegated++
	r.delegTotal++
	r.send(to, r.delegateRPC, d)
}

// handleDelegate: execute a transaction on behalf of its coordinator.
func (r *Replica) handleDelegate(m *Delegate) {
	if r.execs[m.Id] != nil {
		return
	}
	cs := &coordState{txn: m.Txn == 1, cmds: m.Cmds, execFor: m.Id.R, mask: m.Shards}
	cs.shards = r.shardsOf(m.Cmds)
	cs.sh = make(map[int]*shardCoord, len(cs.shards))
	for _, s := range cs.shards {
		sc := &shardCoord{cmds: r.shardCmds(m.Cmds, s), replicas: r.lay.Replicas(s)}
		if m.ReadMask&(1<<uint(s)) != 0 {
			sc.read = true
			cs.reads++
			for _, kv := range m.Vals {
				if r.lay.ShardOfKey(kv.K) == s {
					sc.vals = append(sc.vals, kv)
				}
			}
		}
		cs.sh[s] = sc
	}
	r.execs[m.Id] = cs
	r.executedFor++
	r.execForTotal++
	r.startReads(m.Id, cs)
}

// handleResult: the designated replica executed a transaction we coordinate.
func (r *Replica) handleResult(m *Result) {
	cs := r.coords[m.Id]
	if cs == nil || cs.phase != cDelegated {
		return
	}
	r.sendReply(cs, m.V)
	cs.phase = cApply
	r.maybeForget(m.Id, cs)
}

func (r *Replica) backlogReport() string {
	if r.backlog == BacklogOff {
		return ""
	}
	s := fmt.Sprintf(", backlog: %d delegated, %d executed for others", r.delegated, r.executedFor)
	r.delegated, r.executedFor = 0, 0
	return s
}
