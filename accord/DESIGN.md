# A toy Accord (Entente) in swiftpaxos: design

`protocol: accord` will run the failure-free path of Entente, the protocol of
Cassandra-Accord, next to Janus (`janus/`) and EPaxos (`epaxos/`) on the
same code base: the same RPC layer, state machine, sharding and client. The
aim is to compare the protocols themselves, without the costs of Cassandra's
implementation.

The specification is the OSDI'26 paper (`accord.pdf`), not CEP-15:
Figure 14 (steady state, multi-partition, with the optimisation of §B.1 and
the medium path) and Figure 12 (execution). Line numbers below refer to
these figures. The Java implementation (`cassandra-accord`, `accord-core`)
is used only to check the choices that the benchmarks depend on.

## Scope

Implemented: the steady state of Figure 14 at ballot 0, with its three paths
(fast, medium, slow), the optimisation of §B.1 (switchable), multi-partition
transactions, and the execution protocol of Figure 12.

Left out, as in `janus/`:

- recovery (Figures 13 and 15): no `Recover`, `TryRecover` or ballots
  above 0, and no `Nop`. The fields `bal` and `abal` exist but stay at 0. A
  crashed coordinator leaves its transactions blocked.
- durability: no journal, nothing written to disk.
- topology changes and epochs.
- ephemeral reads (single-key read-only transactions, §6). The Calvin
  benchmark has none.

## Model

- **Partitions and replicas.** The layout of `janus/shard.go`: replicas
  `[s*k, (s+1)*k)` replicate shard `s`, a key lives in shard
  `key mod #shards`. `R(S)` is the replicas of shard `S`, `Π(tx)` the
  shards a transaction touches, `R_tx` their replicas. `n = k`,
  `f = (k-1)/2`.
- **Transactions.** A client sends a `TXN` command (a list of single-key
  commands, `state.EncodeTxn`), as for Janus. Following §7 of the paper,
  the coordinator computes the writes from the values read (Figure 12, line
  104), so a write may depend on any value read. Two kinds are needed:
  - plain commands: `GET`, `PUT`, and `INCR`, whose write the coordinator
    computes as the value read plus the delta;
  - a guard on the whole transaction: "write only if the sum of the
    counters read is non-negative", for the Calvin benchmark's constraint
    check. Janus cannot express it; this is the same check as
    `checkAndIncrement` in YCSB.
- **Conflicts.** Two transactions conflict if they access a common key and
  one of them writes it.
- **Identifiers and timestamps.** A timestamp is a pair (hybrid logical
  clock, replica id), ordered lexicographically. `new_id` reads the clock
  (line 3). "`max(...) + 1`" (line 11) increments the clock part, and the
  proposal is then `max{id.t0, (t, p)}` (line 14).
- **Coordinator.** The replica the client contacts is `initCoord(id)`, as in
  `janus/`. For each shard `S`, `initPartitionCoord(id, S)` is the replica of
  `S` nearest to it (itself if it replicates `S`). Reads (line 102) go to the
  nearest replica of each shard.

## Messages

| Message | Lines | From → to | Content |
| --- | --- | --- | --- |
| `Submit` | 5–8 | coordinator → `initPartitionCoord(id, S)` (only with §B.1) | id, the commands of `S` |
| `PreAccept` | 9–15 | → `R(S)` | id, the commands of `S`, `D0`, `isCoordFastParticipant` |
| `PreAcceptOK` | 16–23 | → coordinator | id, proposed timestamp, dependencies, `isCoordFastParticipant` |
| `FastAccept` / `FastAcceptOK` | 24–30 | coordinator ↔ `initPartitionCoords(id)` (only with §B.1) | id, dependencies |
| `Accept` / `AcceptOK` | 31–40 | coordinator ↔ `R_tx` | ballot, id, timestamp, dependencies / dependencies at that timestamp |
| `Commit` (+ `Stable`) | 41–49 | → `R_tx` | ballot, id, timestamp, dependencies, `dep+`, path |
| `CommitOK` | 50–52 | → coordinator (slow path only) | ballot, id |
| `Read` / `ReadOK` | 100–109 | coordinator ↔ a nearby replica of each `S` | id, keys / values (the results, for a one-shot transaction) |
| `Apply` | 106, 110–113 | → `R_tx` | id, writes |
| `Applied`, `Forget` | (not in the paper) | see "Dependency sets" | id |
| `ReadWait`, `Delegate`, `Result` | (not in the paper) | see "Backlog execution" | id, key, queue / transaction, values read / reply |
| `Ready` | (not in the paper) | replica → the replica at its position in each other shard; see "One-shot transactions" | id, shard |

Each replica receives only the commands of its own shards, like Java with
`send_minimal = MINIMAL`. When `Commit` and `Stable` go out together (the
fast and medium paths), they are one message. Messages a replica sends to
itself are handled at once, without the network.

## Paths

After `PreAcceptOK` from a quorum of `n − f` replicas of each shard
(line 17), with `t` the largest timestamp proposed:

- **Fast path** (1 round trip): a fast quorum `Qf` of `n − e` replicas of
  each shard proposed `id.t0` (line 20). The coordinator sends
  `Commit + Stable` with the union of the dependencies. With §B.1 it first
  sends `FastAccept` to the shards' initial coordinators (lines 22–30). When
  the coordinator replicates every shard of the transaction, that message is
  local and costs nothing.
- **Medium path** (2 round trips): `n − f` replicas proposed `id.t0` but not
  `n − e`. `Accept`, then `Commit + Stable` with `dep+` (line 39).
- **Slow path** (3 round trips): `Accept` at `t`, `Commit`, `CommitOK`, then
  `Stable` (lines 40, 46, 50–52).

**The size of the fast quorum.** It is set by `e`, which can be changed in
the configuration:

- Without §B.1, `e ≤ (n − f − 1)/2`. For `n = 5`, `e = 1`, so the fast
  quorum is 4 of 5.
- With §B.1, `e ≤ (n − f + 1)/2`. For `n = 5`, `e = 2`, so the fast quorum
  is 3 of 5. The condition of line 20 then also holds per shard when the
  shard's initial coordinator did not take part
  (`isCoordFastParticipant = false`), with one extra matching reply.

The Java code computes the same sizes: `Shard.fastQuorumSize`, 4 when
unoptimised and 3 with the privileged coordinator with dependencies. It uses
the optimisation only for single-key transactions on a shard the coordinator
replicates (`Node.computeBestDefaultTxnIdFlags`, `TopologyCollector.one`),
and otherwise falls back to 4. The paper instead extends §B.1 to every
transaction through `Submit`. The toy offers `accordOptimise: none | local |
all` (default `local`: 3 of 5 on the coordinator's own shard, for any number
of keys). None of them is Java's rule: see `JAVA_DIFFERENCES.md`, entry 1.

## Execution (Figure 12)

Once `id` is stable at its coordinator:

1. For each shard `S` of the transaction, `Read` goes to the nearest replica
   of `S`. That replica answers once `id` is stable there, and once every
   dependency in `dep ∪ dep+` is committed and, if its timestamp is lower,
   executed (line 108).
2. The coordinator computes the writes from the values read (`INCR`, the
   guard), replies to the client, and sends `Apply(id, writes)` to `R_tx`
   (lines 104–106). The client thus gets its reply after one more round trip
   to the nearest replica of each shard.
3. A replica applies `Apply` under the same condition (line 111), and marks
   `id` executed. Transactions blocked on `id` are then re-examined.

With backlog execution (below, on by default), the coordinator of a
transaction whose read must wait behind others hands steps 1 and 2 over to
the designated replica of the contended key. A one-shot transaction (below,
on by default) is not executed this way: each replica executes it under the
condition of step 3, and the coordinator reads the results.

Execution has no strongly connected components to compute, unlike Janus:
dependencies with a higher timestamp are not waited for. Each transaction
keeps a counter of the dependencies it still waits for, and each transaction
a list of those waiting for it. This makes execution incremental, as in
`janus/` (`waiters`).

## Dependency sets

The paper keeps every conflicting transaction with a lower initial timestamp
as a dependency (lines 12, 36). Unbounded, these sets grow with the run: at
CI 0.01 (100 hot keys per shard, about 10 accesses per second each), a hot
key would have about 900 entries after 90 s, and every transaction would
carry them. The Java implementation prunes them through durability
(`RedundantBefore`, sync points).

Janus's pruning ("a committed write covers its dependencies") relies on the
transitivity of EPaxos-style dependencies. It does not hold here: a
transaction does not wait for a dependency that ends up with a higher
timestamp, and so does not inherit that dependency's own dependencies.

The toy prunes a transaction once **every replica of its shards has executed
it**:

- each replica sends `Applied(id)` to the coordinator after applying it;
- once the coordinator has `Applied` from all of `R_tx`, it sends
  `Forget(id)` to `R_tx`, in batches every 10 ms;
- on `Forget`, a replica removes `id` from the conflict lists of its keys.

This is safe for execution: a later transaction can only be executed after
`id` at every replica, because each one has already executed `id`. It is not
safe for recovery, which the toy leaves out. Each key also keeps the largest
committed timestamp seen, which is never pruned, so that line 11 still
orders later transactions after forgotten ones. The cost is one `Applied`
per replica per transaction and one batched `Forget`, about what Java spends
on durability.

## State per replica

- per transaction: phase (`initial`, `preaccepted`, `fastaccepted`,
  `accepted`, `committed`, `stable`, `executed`), `ts`, `dep`, `dep+`, the
  local commands, `D0`, `isCoordFastParticipant`, `bal = abal = 0`, the
  count and list of waits for execution;
- per key: the conflicting transactions not yet forgotten, with `t0`, the
  current timestamp and whether they write; the largest timestamp seen;
- at the coordinator: the replies per shard, the path, the values read, the
  `Applied` received.

## Integration and validation

1. Package `accord/` with `wire.go` (messages, encoding as in `janus/wire.go`),
   `accord.go`, `accord_test.go`. `protocol: accord` in the configuration,
   with `replicasPerShard` as for Janus.
2. Unit tests on a simulated network, as `janus_test.go`: each path, the
   multi-shard case, the execution order under conflicts, and a check that
   concurrent increments leave every counter at its number of increments.
3. YCSB: `SwiftPaxosClient` gains the guard (`checkAndIncrement`), and
   `calvin_ubench.sh` a protocol `swiftpaxos-accord` (`protocols.csv`).
4. A local run with simulated latencies (`latency_simulation`), against
   Janus, before any cloud run. Then check the share of fast, medium and slow
   paths against Cassandra-Accord.

## Decisions

- The optimisation of §B.1 is implemented both ways: `accordOptimise: local`
  (the default; not Java's rule, which grants it to single-key transactions
  only: `JAVA_DIFFERENCES.md`, entry 1), `all` (as the paper) and `none`. The option is
  `accordOptimise` in the configuration file, or the flag `-accordOptimise`.
- Dependencies are pruned once a transaction is executed everywhere, as
  above.
- The package and the protocol are named `accord`; Entente is the paper's
  name.
- Deadline-ordered delivery of contended PreAccepts is implemented, as in
  the Cassandra image (below), and on by default.
- Backlog execution is implemented, as in the Cassandra image (below), and
  on by default, with the designated replicas at position 0.
- One-shot transactions are executed by every replica (below), with a
  barrier across their shards, by default (`accordOneShot`: `sync`; also
  `nosync`, and `off` as the Cassandra image). Backlog execution then only
  applies to the other transactions.

## Differences with the Java implementation

`JAVA_DIFFERENCES.md` lists them, with their effect on the benchmarks and
whether the toy should follow Java. Keep it up to date.

## Deadline-ordered delivery (deadline.go)

The Cassandra implementation (`service/accord/execution/deadline`, not in
the paper) holds a contended PreAccept at a replica until `t0 + Y`, where `Y`
is the largest one-way latency from any replica to this one, and releases
the held PreAccepts strictly in the order of their `t0`. With synchronised
clocks, every PreAccept with a lower `t0` has arrived by then: a replica
sees the transactions of a hot key in timestamp order and proposes `t0` to
more of them, at the price of up to `Y` of latency. The Go version follows
it:

- A PreAccept is contended if one of its keys had a transaction with an
  initial timestamp in the last 100 ms recorded on it, or a PreAccept over it
  is held (`preaccept_deadline_contention_window`).
- `Y` is half the largest round trip measured at start-up (the smallest
  of the beacon round trips to each peer, `MinLatencies`), at most 200 ms. A PreAccept is released at
  `min(t0 + Y, arrival + 200 ms)` (`preaccept_deadline_max_penalty`), and
  only after every held PreAccept with a lower `t0`.
- The option is `accordDeadline` (`-accordDeadline`): `on` (the default),
  `off`, or a fixed `Y` such as `120ms`. Every 10 s, the replica logs what it
  held.
- Holding reorders the messages of one coordinator: a transaction decided
  without this replica may be executed and forgotten before its PreAccept is
  released. The PreAccept is then dropped.

On the contended counter test with `Y` = 20 ms (5 replicas), the slow path
falls from about 113 of 601 transactions to 21.

## Backlog execution (backlog.go)

Executing each transaction at its coordinator makes the transactions of a
hot key a chain across regions: a transaction reads the key once the
previous one's writes reached the replica it reads from, and its coordinator
sent them only after its own reads, usually from another region. Each step
costs a one-way delay between two regions (about 73 ms on AWS), which bounds
the throughput of a hot key; the coordinator also waits for every shard's
reads, which ties the chains of two-partition transactions together. On AWS
at ci = 0.01 this held Go at about 2,000 tx/s.

The Cassandra image executes contended transactions at a designated replica
(`coordinator_backlog_execution: DESIGNATED`, with `follow` and `PRECEDENCE`;
accord-core `local/cfk/ExecuteTxnBacklog`), so that a key's chain stays in
one region. The Go version:

- Each key has a designated replica, one of its shard's: the one at position
  `accordBacklog` in the shard (default 0), or with `hash`, one chosen by
  hashing the key. On AWS the position of a replica in its shard is its
  region (`cluster.sh` starts the replicas shard by shard, region by
  region), so a position designates one region for every contended chain:
  where Java's chains settle (the region of the lowest node id, as Cassandra
  gives no `executionPreference`).
- The coordinator of a stable transaction reads from nearby replicas as
  before, with `Read.Notify`. A replica that must wait answers `ReadWait`:
  the transaction's key with the most conflicting transactions queued before
  it there (not executed, with a lower timestamp, or not committed with a
  lower initial timestamp), and their number.
- Once every shard has answered or said it waits, if one has at least 2
  queued (`backlogMinDepth`), the coordinator sends `Delegate` (the commands,
  the values already read) to the designated replica of the smallest such
  key, unless it is nearby (smallest round trip below 10 ms, measured at
  start-up). Otherwise it executes the transaction itself. Behind a single
  transaction, the trip to the designated replica costs more than it saves.
- The designated replica reads the other shards from replicas near it (its
  own region), computes the writes as a coordinator does, sends `Apply` to
  every replica, and `Result` (the reply) to the coordinator, which answers
  the client. `Applied` still goes to the coordinator, which may receive it
  before `Result`, and which forgets the transaction as before.

When the designated replica replicates the key it executes, it reads it from
itself: once it applies a transaction, the next one on the key is read,
executed and applied in the same pass of its event loop. Every replica of a
shard returns the same values for a transaction (it answers once the
transactions before it are executed), so the values the coordinator already
read, and the execution at another replica, do not change the guarantees.
The coordinator's own reads, still pending, are answered later and ignored.

Not implemented: following the chains (Java learns where each key's chain
executes, Go fixes the region), claims, relaying Apply per region, and a
fallback if the designated replica fails. Every 10 s the replica logs the
transactions it delegated and those it executed for others.

Effect, in the simulation of the AWS deployment (`wan_test.go`, ci = 0.01,
800 clients per site): 1,572 tx/s off, 2,953 with `hash`, 5,301 at position
0 (Singapore) and 5,693 at position 2 (Ashburn), the latter two using the
12 cores of the machine. `hash` levels off near 3,000 tx/s: two-partition
transactions whose hot keys are designated in two regions cost their chains
two one-way delays. At ci = 0.0001 it costs nothing. On AWS (21 December,
ci = 0.01, position 0) the throughput no longer levels off near 2,000 tx/s:
6,539 at 1,024 clients per site and 12,345 at 2,048. Details in
`JAVA_DIFFERENCES.md`, entry 4.

## One-shot transactions (oneshot.go)

Backlog execution keeps the chain of a hot key in one region, but that
region executes every contended transaction, and a transaction coordinated
elsewhere still pays the round trip to it. A transaction whose shards need
no values from each other needs no single executor at all. Each command
computes its result and its write from its own key, so a transaction is
one-shot unless it has a guard (`state.GUARD`) over the keys of several
shards. The coordinator decides it when the transaction arrives, and says
so in the `Commit` messages. A guard over a single shard goes to the
replicas of that shard with its commands.

- Each replica of a shard executes its part of a one-shot transaction when
  it would answer a `Read` on the coordinator path: once the transaction is
  stable there, and the conflicting transactions with a lower timestamp are
  executed there, by either path. It applies the writes, keeps the results,
  and sends `Applied` to the coordinator. No `Apply` is sent.
- Barrier (`sync`, the default), as the `MStable` messages of Tempo's
  multi-partition protocol: a replica ready to execute a transaction sends
  `Ready` to the replica at the same position in each other shard of the
  transaction, and executes it once it received `Ready` from all of them. On
  AWS a position is a region, so this costs a hop within the region. The
  pairing is symmetric, so every replica hears from its partners. A replica
  cannot execute a transaction before its partners' `Ready`, so none
  arrives after the transaction is forgotten.
- Without the barrier (`nosync`), a replica executes as soon as it is
  ready. Accord does not need the barrier: a transaction is stable only once
  a quorum of every shard knows its timestamp, so a conflicting transaction
  that starts later is ordered after it, and waits for it, in every shard.
  On the coordinator path too, `Apply` may reach one shard long before
  another.
- The coordinator sends its `Read`s as before, to the nearest replica of each
  shard whose commands read. That replica answers with the results once it
  has executed the transaction, or at once if it already has.

Every replica of a shard executes the transactions of a key in timestamp
order from the same state, so each computes the writes that a coordinator
would have computed from the values read at one of them: the guarantees do
not change. `TestOneShot` mixes one-shot transactions and guarded ones on two
shards (coordinator path) on the same keys.

Effect, in the simulation of the AWS deployment (`wan_test.go`, 20 s, client
routing; "coordinator" is the coordinator path with backlog execution at
position 0):

| ci | Clients per site | Coordinator | One-shot, barrier | One-shot, no barrier |
| --- | --- | --- | --- | --- |
| 0.01 | 200 | 1,979 tx/s, p99 1,077 ms | 2,264, p99 817 | 2,282, p99 813 |
| 0.01 | 400 | 3,040, p99 1,092 | 3,506, p99 851 | 3,526, p99 849 |
| 0.01 | 800 | 5,008, p99 1,134 | 6,018, p99 862 | 6,072, p99 862 |
| 0.0001 | 200 | 5,201 | 5,268 | 5,267 |
| 0.0001 | 400 | 8,665 | 9,005 | 8,994 |

The barrier costs nothing measurable. A replica waits 4.5–6 ms at it on
average at ci = 0.01 and 1–2 ms at ci = 0.0001, the gap between the two
shards' replicas becoming ready rather than the hop itself. At 800 clients
per site the 12 cores of the machine are the limit (CPU 1,050%). At ci =
0.01 latency now comes from the commit protocol: 84% of the transactions
take the slow path at 800 clients per site, and a transaction waits for
its dependencies to commit. Every 10 s a replica logs the transactions it
coordinated as one-shot, those it executed, and the mean wait at the
barrier.

On AWS (21 December), as predicted: at ci = 0.01, 13–20% more throughput
than backlog execution from 128 clients per site (14,726 tx/s at 2,048),
and 0.3–4.4% more at ci = 0.0001 (38,047 tx/s at 2,048). Details in
`JAVA_DIFFERENCES.md`, entry 3.

## Implementation notes

Choices the pseudocode leaves open, or that the tests showed necessary:

- **Unique timestamps.** Every timestamp a replica produces, initial or
  proposed (line 11), comes from one clock that never returns the same value
  twice (`uniqueAtLeast`, as `Node.uniqueNow` in Java). A first version
  proposed `(max + 1, replica)` without advancing the clock: a replica could
  then propose for one transaction the timestamp it later gave another as
  t0. Two conflicting transactions with equal timestamps wait for neither,
  and the counter test lost increments.
- **Line 11** proposes t0 if every conflicting timestamp is lower, and
  otherwise a fresh timestamp above the highest one. The clock also moves
  past every timestamp received (hybrid logical clock).
- **The quorum of lines 17–19.** When the fast path fails, the coordinator
  uses the replies that proposed t0 if they form a slow quorum of each shard
  (with the shard's initial coordinator among them, with §B.1): the
  transaction then takes the medium path. Otherwise it uses every reply, and
  the slow path. Using every reply always gave the slow path. With §B.1 and
  `n = 5`, the fast quorum (3) is the slow quorum, so there is no medium path.
- **Dependencies per shard.** Each shard's replicas get only the
  dependencies its own replicas computed (on its keys), so every dependency
  a replica waits for has a Commit coming to it.
- **Accept and Commit carry the shard's commands**, for a replica whose
  PreAccept has not arrived (with §B.1, PreAccept and Accept come from
  different replicas). Such a replica accepts as well. This replaces the
  guards on the phase (lines 32, 42), which only matter for recovery.
- **Reads.** A shard whose commands read nothing (only `PUT`, `DELETE`)
  gets no `Read`. `GET`, `INCR` and `UPDATE` read their key.
- **The nearest replica** of a shard, where the coordinator reads, is the
  first of the shard in `PreferredPeerOrder`, which `orderPeers` sorts by
  the smallest beacon round trip to each peer (`replica.MinLatencies`).
  swiftpaxos's `ComputeClosestPeers` orders by the sum of the round trips
  received divided by the number of beacons sent, so replies lost or late
  under load made same-region peers look far away: on AWS (20 December),
  reads went across continents, and a read of a hot key waited up to 3 s.
  The replica logs the order it uses at start-up.
- **Read diagnostics.** Every 10 s, the busy log line also counts the Reads
  answered at once, and those that waited for an uncommitted or an
  unexecuted dependency, with the mean wait of each (`readStats`).
- **Routing in the client** (`client/route.go`, off by default): with
  `SWIFTPAXOS_ROUTE_SHARDSIZE=k`, the client sends a transaction to the
  replica of its first key's shard in its own data center instead of its
  closest replica. Coordination is then spread over the data center's
  replicas, and a transaction on a single shard is coordinated by one of
  its replicas, so it takes the fast quorum of §B.1.
- **Not supported:** `SCAN` (a transaction with one is answered with no
  results).
- **The guard** (`state.GUARD`, `state.Guard(column)`) is a pseudo-command
  of the transaction. Janus rejects a transaction that contains one.
- **Forgetting.** `Forget` batches go to every replica every 10 ms. Forgotten
  identifiers are kept for 15 to 30 s, for the dependencies still in flight.

## Tests

`go test ./accord` (about 80 s), in the three modes of `accordOptimise`:

- `TestFastQuorum`: the fast quorum sizes of Java for n = 1, 3, 5, 7.
- `TestTxnsBasic`: reads, writes, the column model, deletes, the guard,
  single commands, malformed transactions, on two shards.
- `TestCounters`: concurrent increments of hot counters on one and two
  shards, half of them guarded. Every increment counts once, no value is
  returned twice.
- `TestDeadline`: `TestCounters` and `TestConcurrentTxns` with
  deadline-ordered delivery (`Y` = 20 ms); some PreAccepts must be held.
- `TestConcurrentTxns`: random transactions. The replicas of a shard write
  each key in the same order, which is that of the timestamps; every read
  returns the latest write in timestamp order; timestamps and real time are
  acyclic (strict serializability); every transaction is forgotten in the
  end.
- `TestBacklog`: `TestCounters` and `TestConcurrentTxns` with backlog
  execution off, by hash and at position 1 (the other tests use the default,
  position 0), and the one-shot path off; transactions must be delegated
  (none when off).
- `TestOneShot`: `TestTxnsBasic` (with guards on one shard), `TestCounters`
  and `TestConcurrentTxns` (also on 3 shards) with the one-shot path, with
  and without the barrier. Half of `TestCounters`' clients send a guard, so
  that guarded transactions on two shards take the coordinator path on the
  same keys as one-shot ones.
- `TestWAN` (skipped unless `ACCORD_WAN` is set): the Calvin micro-benchmark
  on the AWS deployment simulated in one process (`linkDelay` delays each
  message by the one-way latency between the regions of its replicas).
  For example `ACCORD_WAN=20 ACCORD_CLIENTS=800 ACCORD_ONESHOT=nosync go
  test ./accord -run TestWAN -v`. At ci = 0.01, with backlog execution and
  the one-shot path off, it gives the throughput measured on AWS on 20
  December.

All three paths occur in these tests. `go test -race` reports races only in
the test harness and in `replica/replica.go`'s connection set-up, as for
Janus: the protocol state is only touched by the replica's event loop.
