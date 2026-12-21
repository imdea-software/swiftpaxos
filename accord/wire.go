package accord

import (
	"encoding/binary"
	"errors"
	"io"

	fastrpc "github.com/imdea-software/swiftpaxos/rpc"
	"github.com/imdea-software/swiftpaxos/state"
)

// Messages of the protocol (DESIGN.md, "Messages"). Line numbers refer to
// Figures 12 and 14 of the paper. Encoding: little endian, lengths on 4 bytes.

// Ts is a timestamp: a hybrid logical clock reading and the replica that
// produced it, ordered lexicographically. A transaction is identified by its
// initial timestamp t0, produced by its coordinator (so TxnId.R is the
// coordinator).
type Ts struct {
	T uint64
	R int32
}

type TxnId = Ts

func (a Ts) Less(b Ts) bool { return a.T < b.T || (a.T == b.T && a.R < b.R) }

func maxTs(a, b Ts) Ts {
	if a.Less(b) {
		return b
	}
	return a
}

// Paths of a transaction (Figure 3).
const (
	FAST uint8 = iota
	MEDIUM
	SLOW
)

const maxLen = 1 << 28

var errLen = errors.New("accord: bad length")

type enc struct {
	w   io.Writer
	buf [12]byte
}

func (e *enc) u8(v uint8) {
	e.buf[0] = v
	e.w.Write(e.buf[:1])
}

func (e *enc) i32(v int32) {
	binary.LittleEndian.PutUint32(e.buf[:4], uint32(v))
	e.w.Write(e.buf[:4])
}

func (e *enc) u64(v uint64) {
	binary.LittleEndian.PutUint64(e.buf[:8], v)
	e.w.Write(e.buf[:8])
}

func (e *enc) bytes(b []byte) {
	e.i32(int32(len(b)))
	e.w.Write(b)
}

func (e *enc) ts(t Ts) {
	binary.LittleEndian.PutUint64(e.buf[:8], t.T)
	binary.LittleEndian.PutUint32(e.buf[8:12], uint32(t.R))
	e.w.Write(e.buf[:12])
}

func (e *enc) ids(ids []TxnId) {
	e.i32(int32(len(ids)))
	for _, t := range ids {
		e.ts(t)
	}
}

func (e *enc) cmds(cs []state.Command) {
	e.i32(int32(len(cs)))
	for _, c := range cs {
		e.u8(uint8(c.Op))
		e.u64(uint64(c.K))
		e.bytes(c.V)
	}
}

func (e *enc) kvs(kv []KV) {
	e.i32(int32(len(kv)))
	for _, x := range kv {
		e.u64(uint64(x.K))
		e.u8(boolByte(x.Present))
		e.bytes(x.V)
	}
}

func boolByte(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}

type dec struct {
	r   io.Reader
	buf [12]byte
	err error
}

func (d *dec) fill(n int) bool {
	if d.err != nil {
		return false
	}
	_, d.err = io.ReadFull(d.r, d.buf[:n])
	return d.err == nil
}

func (d *dec) u8() uint8 {
	if !d.fill(1) {
		return 0
	}
	return d.buf[0]
}

func (d *dec) i32() int32 {
	if !d.fill(4) {
		return 0
	}
	return int32(binary.LittleEndian.Uint32(d.buf[:4]))
}

func (d *dec) u64() uint64 {
	if !d.fill(8) {
		return 0
	}
	return binary.LittleEndian.Uint64(d.buf[:8])
}

func (d *dec) length() int {
	n := d.i32()
	if d.err == nil && (n < 0 || n > maxLen) {
		d.err = errLen
	}
	if d.err != nil {
		return 0
	}
	return int(n)
}

func (d *dec) bytes() []byte {
	n := d.length()
	if d.err != nil {
		return nil
	}
	b := make([]byte, n)
	_, d.err = io.ReadFull(d.r, b)
	return b
}

func (d *dec) ts() Ts {
	if !d.fill(12) {
		return Ts{}
	}
	return Ts{binary.LittleEndian.Uint64(d.buf[:8]), int32(binary.LittleEndian.Uint32(d.buf[8:12]))}
}

func (d *dec) ids() []TxnId {
	n := d.length()
	ids := make([]TxnId, 0, n)
	for i := 0; i < n && d.err == nil; i++ {
		ids = append(ids, d.ts())
	}
	return ids
}

func (d *dec) cmds() []state.Command {
	n := d.length()
	cs := make([]state.Command, 0, n)
	for i := 0; i < n && d.err == nil; i++ {
		op := state.Operation(d.u8())
		k := state.Key(d.u64())
		v := d.bytes()
		cs = append(cs, state.Command{Op: op, K: k, V: v})
	}
	return cs
}

func (d *dec) kvs() []KV {
	n := d.length()
	kv := make([]KV, 0, n)
	for i := 0; i < n && d.err == nil; i++ {
		k := state.Key(d.u64())
		p := d.u8() != 0
		v := d.bytes()
		kv = append(kv, KV{k, v, p})
	}
	return kv
}

// KV is a value read or written at a key (Present = false: the key is absent,
// or deleted).
type KV struct {
	K       state.Key
	V       state.Value
	Present bool
}

// Submit (§B.1, lines 5-8): the coordinator hands the part of a transaction on
// shard S to the initial coordinator of S, which pre-accepts it on S.
type Submit struct {
	Id     TxnId
	Shards uint64
	Cmds   []state.Command
}

func (m *Submit) New() fastrpc.Serializable { return new(Submit) }
func (m *Submit) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.u64(m.Shards)
	e.cmds(m.Cmds)
}
func (m *Submit) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Shards = d.u64()
	m.Cmds = d.cmds()
	return d.err
}

// PreAccept (line 9) carries the commands of the transaction on the shard of
// the recipient, and with §B.1 the initial dependencies D0 and whether the
// shard's initial coordinator takes part in the fast path.
type PreAccept struct {
	Id        TxnId
	Shards    uint64
	Cmds      []state.Command
	Opt       uint8 // §B.1 in use for this transaction
	CoordFast uint8 // isCoordFastParticipant
	D0        []TxnId
}

func (m *PreAccept) New() fastrpc.Serializable { return new(PreAccept) }
func (m *PreAccept) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.u64(m.Shards)
	e.cmds(m.Cmds)
	e.u8(m.Opt)
	e.u8(m.CoordFast)
	e.ids(m.D0)
}
func (m *PreAccept) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Shards = d.u64()
	m.Cmds = d.cmds()
	m.Opt = d.u8()
	m.CoordFast = d.u8()
	m.D0 = d.ids()
	return d.err
}

// PreAcceptOK (line 15): the timestamp proposed by a replica and the
// conflicting transactions with a lower initial timestamp.
type PreAcceptOK struct {
	Id        TxnId
	Replica   int32
	Ts        Ts
	CoordFast uint8
	Deps      []TxnId
}

func (m *PreAcceptOK) New() fastrpc.Serializable { return new(PreAcceptOK) }
func (m *PreAcceptOK) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Replica)
	e.ts(m.Ts)
	e.u8(m.CoordFast)
	e.ids(m.Deps)
}
func (m *PreAcceptOK) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Replica = d.i32()
	m.Ts = d.ts()
	m.CoordFast = d.u8()
	m.Deps = d.ids()
	return d.err
}

// FastAccept (line 24), with §B.1: sent to the initial coordinators of the
// shards before committing on the fast path.
type FastAccept struct {
	Id   TxnId
	Deps []TxnId
}

func (m *FastAccept) New() fastrpc.Serializable { return new(FastAccept) }
func (m *FastAccept) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.ids(m.Deps)
}
func (m *FastAccept) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Deps = d.ids()
	return d.err
}

// FastAcceptOK (line 27).
type FastAcceptOK struct {
	Id      TxnId
	Replica int32
}

func (m *FastAcceptOK) New() fastrpc.Serializable { return new(FastAcceptOK) }
func (m *FastAcceptOK) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Replica)
}
func (m *FastAcceptOK) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Replica = d.i32()
	return d.err
}

// Accept (line 31). It also carries the commands of the recipient's shard, in
// case its PreAccept has not arrived (with §B.1, PreAccept and Accept come
// from different replicas).
type Accept struct {
	Id     TxnId
	Ballot int32
	Ts     Ts
	Shards uint64
	Cmds   []state.Command
	Deps   []TxnId
}

func (m *Accept) New() fastrpc.Serializable { return new(Accept) }
func (m *Accept) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Ballot)
	e.ts(m.Ts)
	e.u64(m.Shards)
	e.cmds(m.Cmds)
	e.ids(m.Deps)
}
func (m *Accept) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Ballot = d.i32()
	m.Ts = d.ts()
	m.Shards = d.u64()
	m.Cmds = d.cmds()
	m.Deps = d.ids()
	return d.err
}

// AcceptOK (line 36): the conflicting transactions with an initial timestamp
// lower than the accepted timestamp.
type AcceptOK struct {
	Id      TxnId
	Replica int32
	Ballot  int32
	Deps    []TxnId
}

func (m *AcceptOK) New() fastrpc.Serializable { return new(AcceptOK) }
func (m *AcceptOK) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Replica)
	e.i32(m.Ballot)
	e.ids(m.Deps)
}
func (m *AcceptOK) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Replica = d.i32()
	m.Ballot = d.i32()
	m.Deps = d.ids()
	return d.err
}

// Commit (line 41), with the Stable message of the fast and medium paths
// (Stable = 1). Deps and DepsPlus are those of the recipient's shard. OneShot:
// the replicas execute the transaction (oneshot.go).
type Commit struct {
	Id       TxnId
	Ballot   int32
	Ts       Ts
	Shards   uint64
	Path     uint8
	Stable   uint8
	OneShot  uint8
	Cmds     []state.Command
	Deps     []TxnId
	DepsPlus []TxnId
}

func (m *Commit) New() fastrpc.Serializable { return new(Commit) }
func (m *Commit) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Ballot)
	e.ts(m.Ts)
	e.u64(m.Shards)
	e.u8(m.Path)
	e.u8(m.Stable)
	e.u8(m.OneShot)
	e.cmds(m.Cmds)
	e.ids(m.Deps)
	e.ids(m.DepsPlus)
}
func (m *Commit) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Ballot = d.i32()
	m.Ts = d.ts()
	m.Shards = d.u64()
	m.Path = d.u8()
	m.Stable = d.u8()
	m.OneShot = d.u8()
	m.Cmds = d.cmds()
	m.Deps = d.ids()
	m.DepsPlus = d.ids()
	return d.err
}

// CommitOK (line 46), on the slow path.
type CommitOK struct {
	Id      TxnId
	Replica int32
	Ballot  int32
}

func (m *CommitOK) New() fastrpc.Serializable { return new(CommitOK) }
func (m *CommitOK) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Replica)
	e.i32(m.Ballot)
}
func (m *CommitOK) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Replica = d.i32()
	m.Ballot = d.i32()
	return d.err
}

// Stable (line 47), on the slow path.
type Stable struct {
	Id     TxnId
	Ballot int32
}

func (m *Stable) New() fastrpc.Serializable { return new(Stable) }
func (m *Stable) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Ballot)
}
func (m *Stable) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Ballot = d.i32()
	return d.err
}

// Read (line 102): the coordinator asks a replica of a shard for the values of
// the keys that the transaction reads there. With Notify (backlog execution,
// backlog.go), a replica that cannot answer at once says so (ReadWait).
type Read struct {
	Id     TxnId
	From   int32
	Notify uint8
}

func (m *Read) New() fastrpc.Serializable { return new(Read) }
func (m *Read) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.From)
	e.u8(m.Notify)
}
func (m *Read) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.From = d.i32()
	m.Notify = d.u8()
	return d.err
}

// ReadWait (backlog execution, not in the paper): the replica must wait
// before answering a Read with Notify; Key is the transaction's key on its
// shard with the most transactions queued before it there, Depth their number.
type ReadWait struct {
	Id    TxnId
	Shard int32
	Key   state.Key
	Depth int32
}

func (m *ReadWait) New() fastrpc.Serializable { return new(ReadWait) }
func (m *ReadWait) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Shard)
	e.u64(uint64(m.Key))
	e.i32(m.Depth)
}
func (m *ReadWait) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Shard = d.i32()
	m.Key = state.Key(d.u64())
	m.Depth = d.i32()
	return d.err
}

// Delegate (backlog execution): the coordinator of a stable transaction asks
// the designated replica of its contended key to execute it (lines 100-106).
// Cmds are all the commands of the transaction, Vals the values already read
// on the shards of ReadMask.
type Delegate struct {
	Id       TxnId
	Shards   uint64
	Txn      uint8 // the client sent a TXN command
	Cmds     []state.Command
	ReadMask uint64
	Vals     []KV
}

func (m *Delegate) New() fastrpc.Serializable { return new(Delegate) }
func (m *Delegate) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.u64(m.Shards)
	e.u8(m.Txn)
	e.cmds(m.Cmds)
	e.u64(m.ReadMask)
	e.kvs(m.Vals)
}
func (m *Delegate) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Shards = d.u64()
	m.Txn = d.u8()
	m.Cmds = d.cmds()
	m.ReadMask = d.u64()
	m.Vals = d.kvs()
	return d.err
}

// Result (backlog execution): the reply to the client of a delegated
// transaction, which its coordinator forwards.
type Result struct {
	Id TxnId
	V  state.Value
}

func (m *Result) New() fastrpc.Serializable { return new(Result) }
func (m *Result) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.bytes(m.V)
}
func (m *Result) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.V = d.bytes()
	return d.err
}

// Ready (oneshot.go, the barrier): the replica is ready to execute a one-shot
// transaction on its shard.
type Ready struct {
	Id    TxnId
	Shard int32
}

func (m *Ready) New() fastrpc.Serializable { return new(Ready) }
func (m *Ready) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Shard)
}
func (m *Ready) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Shard = d.i32()
	return d.err
}

// ReadOK (line 109). For a one-shot transaction (oneshot.go), the results of
// the shard's commands, in their order.
type ReadOK struct {
	Id    TxnId
	Shard int32
	Vals  []KV
}

func (m *ReadOK) New() fastrpc.Serializable { return new(ReadOK) }
func (m *ReadOK) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Shard)
	e.kvs(m.Vals)
}
func (m *ReadOK) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Shard = d.i32()
	m.Vals = d.kvs()
	return d.err
}

// Apply (line 106): the writes of the transaction on the recipient's shard.
type Apply struct {
	Id     TxnId
	Writes []KV
}

func (m *Apply) New() fastrpc.Serializable { return new(Apply) }
func (m *Apply) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.kvs(m.Writes)
}
func (m *Apply) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Writes = d.kvs()
	return d.err
}

// Applied (not in the paper): a replica tells the coordinator that it executed
// the transaction (see "Dependency sets" in DESIGN.md).
type Applied struct {
	Id      TxnId
	Replica int32
}

func (m *Applied) New() fastrpc.Serializable { return new(Applied) }
func (m *Applied) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ts(m.Id)
	e.i32(m.Replica)
}
func (m *Applied) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Id = d.ts()
	m.Replica = d.i32()
	return d.err
}

// Forget (not in the paper): transactions executed by every replica of their
// shards, which later transactions need not depend on.
type Forget struct {
	Ids []TxnId
}

func (m *Forget) New() fastrpc.Serializable { return new(Forget) }
func (m *Forget) Marshal(w io.Writer) {
	e := &enc{w: w}
	e.ids(m.Ids)
}
func (m *Forget) Unmarshal(r io.Reader) error {
	d := &dec{r: r}
	m.Ids = d.ids()
	return d.err
}
