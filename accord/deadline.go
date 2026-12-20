package accord

// Deadline-ordered delivery of contended PreAccepts, as in the Cassandra
// implementation (service/accord/execution/deadline, on by default in its
// image): a replica holds a PreAccept over a contended key until
// t0 + Y, where Y is the largest one-way latency from any replica to it, and
// releases the PreAccepts it holds strictly in the order of their t0. If the
// clocks are synchronised, every PreAccept with a lower t0 has arrived by
// then, from wherever it was sent: the replica sees the transactions of a hot
// key in the order of their initial timestamps, and proposes t0 to more of
// them (the fast path), at the price of up to Y of latency.
//
// A key is contended if a transaction with an initial timestamp in the last
// deadlineWindow was recorded on it, or a PreAccept over it is held. A
// PreAccept is never held longer than deadlineMaxPenalty after its arrival,
// in case the coordinator's clock is ahead.

import (
	"container/heap"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	fastrpc "github.com/imdea-software/swiftpaxos/rpc"
)

const (
	// preaccept_deadline_contention_window and preaccept_deadline_max_penalty
	// of the Java implementation (their defaults)
	deadlineWindow     = 100 * time.Millisecond
	deadlineMaxPenalty = 200 * time.Millisecond
	// the number of beacons ComputeClosestPeers sends to each peer (it sums
	// their round trips in Latencies)
	beaconsPerPeer = 20
)

// ParseDeadline reads the value of the accordDeadline option: off (or none),
// on (or empty: Y from the round trips measured at start-up), or a duration
// (Y itself, e.g. 120ms). The result is -1 for measured, 0 for off.
func ParseDeadline(s string) (time.Duration, error) {
	switch strings.ToLower(s) {
	case "", "on":
		return -1, nil
	case "off", "none":
		return 0, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("accordDeadline: %q is not one of on, off, or a positive duration", s)
	}
	return d, nil
}

// heldPreAccept is a PreAccept held until its deadline.
type heldPreAccept struct {
	m        *PreAccept
	acc      []access
	deadline uint64 // HLC, in microseconds
	arrived  time.Time
}

// heldQueue orders the held PreAccepts by initial timestamp (container/heap).
type heldQueue []*heldPreAccept

func (q heldQueue) Len() int            { return len(q) }
func (q heldQueue) Less(i, j int) bool  { return q[i].m.Id.Less(q[j].m.Id) }
func (q heldQueue) Swap(i, j int)       { q[i], q[j] = q[j], q[i] }
func (q *heldQueue) Push(x interface{}) { *q = append(*q, x.(*heldPreAccept)) }
func (q *heldQueue) Pop() interface{} {
	old := *q
	x := old[len(old)-1]
	old[len(old)-1] = nil
	*q = old[:len(old)-1]
	return x
}

// deadlineMsg wakes the event loop up when the first held PreAccept is due.
type deadlineMsg struct{}

func (deadlineMsg) Marshal(io.Writer)         {}
func (deadlineMsg) Unmarshal(io.Reader) error { return nil }
func (deadlineMsg) New() fastrpc.Serializable { return deadlineMsg{} }

// deadlineStats counts what deadline-ordered delivery did (logged with the
// event loop's load).
type deadlineStats struct {
	quiet, assigned, due  int // decisions: not contended, held, already due
	byDeadline, byArrival int // releases
	held                  time.Duration
}

// initDeadline sets Y, once the round trips to the peers are measured.
func (r *Replica) initDeadline(opt time.Duration) {
	switch {
	case opt == 0:
		r.deadlineY = 0
	case opt > 0:
		r.deadlineY = uint64(opt.Microseconds())
	default:
		var max int64
		for p := 0; p < r.N; p++ {
			if int32(p) != r.Id && r.Latencies[p] != math.MaxInt64 && r.Latencies[p] > max {
				max = r.Latencies[p]
			}
		}
		// half the mean round trip, in microseconds
		r.deadlineY = uint64(max / beaconsPerPeer / 2 / 1000)
	}
	if r.deadlineY > uint64(deadlineMaxPenalty.Microseconds()) {
		r.deadlineY = uint64(deadlineMaxPenalty.Microseconds())
	}
	r.Printf("accord: deadline-ordered delivery of contended PreAccepts: Y = %d µs (0: off)", r.deadlineY)
}

// clock is the current time of the hybrid logical clock, without advancing it.
func (r *Replica) clock() uint64 {
	if p := uint64(time.Now().UnixMicro()); p > r.hlc {
		return p
	}
	return r.hlc
}

// contended tells whether a PreAccept over these keys is contended.
func (r *Replica) contended(acc []access, id TxnId, now uint64) bool {
	recent := now - uint64(deadlineWindow.Microseconds())
	for _, a := range acc {
		if r.heldKeys[a.k] > 0 {
			return true
		}
		if ks := r.keys[a.k]; ks != nil && ks.lastId.T >= recent && ks.lastId != id {
			return true
		}
	}
	return false
}

// holdPreAccept holds a PreAccept until its deadline if it is contended, and
// tells whether it did.
func (r *Replica) holdPreAccept(m *PreAccept) bool {
	if r.deadlineY == 0 {
		return false
	}
	if x := r.txns[m.Id]; x != nil && x.phase != INITIAL {
		return false // a later phase is here already
	}
	acc := accessOf(m.Cmds)
	now := r.clock()
	if !r.contended(acc, m.Id, now) {
		r.dl.quiet++
		return false
	}
	deadline := m.Id.T + r.deadlineY
	if cap := now + uint64(deadlineMaxPenalty.Microseconds()); deadline > cap {
		deadline = cap
	}
	if deadline <= now {
		r.dl.due++
		return false
	}
	r.dl.assigned++
	r.heldTotal++
	heap.Push(&r.held, &heldPreAccept{m: m, acc: acc, deadline: deadline, arrived: time.Now()})
	for _, a := range acc {
		r.heldKeys[a.k]++
	}
	if r.held[0].m == m {
		r.wakeIn(time.Duration(deadline-now) * time.Microsecond)
	}
	return true
}

// releaseHeld delivers the held PreAccepts that are due, in the order of their
// initial timestamps: the first one is due once its deadline has passed, or it
// has been held for deadlineMaxPenalty.
func (r *Replica) releaseHeld() {
	for len(r.held) > 0 {
		h := r.held[0]
		now, waited := r.clock(), time.Since(h.arrived)
		if h.deadline > now && waited < deadlineMaxPenalty {
			d := time.Duration(h.deadline-now) * time.Microsecond
			if rest := deadlineMaxPenalty - waited; rest < d {
				d = rest
			}
			r.wakeIn(d)
			return
		}
		heap.Pop(&r.held)
		for _, a := range h.acc {
			if r.heldKeys[a.k]--; r.heldKeys[a.k] == 0 {
				delete(r.heldKeys, a.k)
			}
		}
		if h.deadline <= now {
			r.dl.byDeadline++
		} else {
			r.dl.byArrival++
		}
		r.dl.held += waited
		// The transaction may have been decided without this replica, executed
		// and forgotten meanwhile: the Forget, sent after the PreAccept by the
		// same coordinator, overtook it here
		if !r.forgotten(h.m.Id) {
			r.preAccept(h.m)
		}
	}
}

// wakeIn makes the event loop call releaseHeld in d (or earlier).
func (r *Replica) wakeIn(d time.Duration) {
	at := time.Now().Add(d)
	if !r.wakeAt.IsZero() && !at.Before(r.wakeAt) {
		return // an earlier wake-up is set
	}
	r.wakeAt = at
	time.AfterFunc(d, func() { r.msgs <- deadlineMsg{} })
}

// onDeadline handles a wake-up.
func (r *Replica) onDeadline() {
	if !r.wakeAt.IsZero() && !time.Now().Before(r.wakeAt) {
		r.wakeAt = time.Time{}
	}
	r.releaseHeld()
}

// deadlineReport describes what deadline-ordered delivery did since the last
// report, and resets the counts.
func (r *Replica) deadlineReport() string {
	s := r.dl
	r.dl = deadlineStats{}
	if r.deadlineY == 0 {
		return ""
	}
	mean := time.Duration(0)
	if n := s.byDeadline + s.byArrival; n > 0 {
		mean = s.held / time.Duration(n)
	}
	return fmt.Sprintf("; PreAccepts: %d not contended, %d held (mean %v), %d already due, %d held now, released %d at their deadline and %d after %v",
		s.quiet, s.assigned, mean.Round(time.Millisecond), s.due, len(r.held), s.byDeadline, s.byArrival, deadlineMaxPenalty)
}

// readStats measures how long Reads wait at a replica, by what blocked them
// (logged with the event loop's load).
type readStats struct {
	n    [4]int           // by blocked: none, uncommitted only, unexecuted only, both
	wait [4]time.Duration // their total wait
}

func (s *readStats) note(x *txn) {
	k := 0
	if x.blockedUncommitted {
		k |= 1
	}
	if x.blockedUnexecuted {
		k |= 2
	}
	s.n[k]++
	s.wait[k] += time.Since(x.readAt)
}

func (s *readStats) report() string {
	mean := func(k int) time.Duration {
		if s.n[k] == 0 {
			return 0
		}
		return (s.wait[k] / time.Duration(s.n[k])).Round(time.Millisecond)
	}
	out := fmt.Sprintf("; reads: %d unblocked (mean wait %v), %d blocked by uncommitted deps (%v), %d by lower unexecuted (%v), %d by both (%v)",
		s.n[0], mean(0), s.n[1], mean(1), s.n[2], mean(2), s.n[3], mean(3))
	*s = readStats{}
	return out
}
