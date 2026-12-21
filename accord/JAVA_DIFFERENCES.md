# Differences between the Go toy and the Java implementation

This file lists where `accord/` (the Go toy) behaves differently from the
Java implementation that the benchmarks compare it with. Keep it up to date:
when either side changes, or when a measurement reveals a difference, add or
amend an entry.

Each entry gives the Java behaviour with a pointer into the code, the Go
behaviour, what it changes in the benchmarks, and a status:

- **same**: no difference that matters for the benchmarks;
- **intended**: a deliberate choice of the toy, a simplification or a change
  of the protocol (then with Java's behaviour as an option);
- **to fix**: the toy should follow Java (or offer Java's behaviour as an
  option, and use it by default);
- **open**: a difference seen in the measurements whose cause is not known.

Versions compared:

- Java: Cassandra 5bd29dbfdf with its Accord module at 77629d16, as built in
  the image `cassandra-accord-opt:b218e9b` (the "Accord-opt" image of the
  evaluation). Its `cassandra.yaml` sets `replica_execution: ALL`,
  `topology_sorter_proximity: LINK_LATENCY`,
  `link_latency_probe_interval: 1s` and
  `preaccept_deadline_penalty: LinkLatencyPreAcceptPenalty`. It does not set
  `permit_fast_path`, so every fast path is permitted.
- Go: branch `accord` at bba26e7; entry 4 since backlog execution
  (`backlog.go`), entry 3 since the execution of one-shot transactions by
  the replicas (`oneshot.go`).
- Benchmark: the Calvin micro-benchmark of cassandra-evaluation
  (`calvin_ubench.sh`): 10 records per transaction, 10% of them on two
  partitions, 3 partitions per region, 5 regions.

## Summary

| # | Topic | Status |
|---|---|---|
| 1 | Privileged-coordinator fast path (§B.1) | to fix |
| 2 | Which replica coordinates (client routing) | to fix (option exists, off by default) |
| 3 | Execution at the replicas | intended: one-shot transactions at every replica in Go (`oneshot.go`, on by default; `off` as Java) |
| 4 | Who executes a contended transaction (backlog execution) | same idea, simpler rule (`backlog.go`, on by default, for the transactions that are not one-shot) |
| 5 | Which replica a coordinator reads from | same rule, static in Go |
| 6 | Deadline-ordered delivery of PreAccepts | same rule, static in Go |
| 7 | Threads and CPU | intended |
| 8 | Durability | intended |
| 9 | Recovery, ballots, epochs, topology changes | intended |
| 10 | Forgetting executed transactions | intended |
| 11 | Ephemeral reads | intended |
| 12 | Transaction language | intended |
| 13 | Placement of keys on shards | intended |
| 14 | Timestamps | same |

## 1. Privileged-coordinator fast path (§B.1) — to fix

**Java.** A new transaction gets a privileged-coordinator fast path (fast
quorum 3 of 5) only if it has a single key. `Node.nextTxnId` calls
`computeBestDefaultTxnIdFlags`, which returns the unoptimised path (4 of 5)
when `mayIntersectMultipleLocalStores(keys)`, defined as `keys.size() > 1`,
whatever shards the keys are on. The reason given: a node splits its data
across several command stores, and a privileged coordinator commits to each
store separately, so a recovery could find the promise of one store and not
of another. A single-key transaction must also be on a shard that the
coordinator replicates, and in its fast-path electorate
(`TopologyCollector.one`). The only way past the key rule is
`Faults.privilegedMultiShard`, an unsafe behaviour injected by burn tests,
not a setting.

**Go.** `accordOptimise` has three modes:

- `local`, the default: 3 of 5 on each shard that the coordinator replicates,
  for any number of keys;
- `all`: every transaction, through `Submit` to each shard's initial
  coordinator, as in the paper;
- `none`: always 4 of 5.

None of them is Java's rule. `DESIGN.md` said `local` was "as Java", which
is wrong.

**Effect.** Every Calvin transaction has 10 keys, so Java always uses 4 of 5.
Measured on AWS on 20 December, at 16 clients per site and low contention:

- Java: no transaction at the 3-of-5 level (Ashburn p5 = p50 = 147 ms).
- Go with `local`, clients at their closest replica: about a quarter of the
  transactions at 3 of 5 (Ashburn p5 to p20 = 112 ms, p50 = 145 ms). These
  are the single-partition transactions whose coordinator holds the
  partition.
- Go with `local` and routing (entry 2): about 85% at 3 of 5 (Ashburn p50 =
  112 ms, 508 tx/s against 423 without routing).

So at low contention, Go's latency is lower than Java's, and its closed-loop
throughput at a given number of clients higher, partly because of this
difference. It does not change the ceiling at high contention (entry 4).

**Fix.** Add a mode that follows Java's rule (privileged path for
single-key transactions only, on a shard the coordinator replicates) and make
it the default. The toy has one store per replica, so Java's reason does not
apply to it, and `local` and `all` stay as options.

## 2. Which replica coordinates (client routing) — to fix

**Java.** The YCSB Cassandra client (`LocalFirstLoadBalancingPolicy`, since
YCSB c3023150) is token aware. It prepares each transaction and binds its
keys, so the driver sends it to a replica of the key of its first update in
the client's region, if there is one. Coordination is spread over the
region's nodes.

**Go.** By default the client sends everything to its closest replica, the
node on the client's own host. That node coordinates all of the region's
transactions, while the region's other nodes only answer as replicas. With
`SWIFTPAXOS_ROUTE_SHARDSIZE=k` (`client/route.go`; `swiftpaxos.route_home=true`
in cassandra-evaluation), the client sends each transaction to the replica of
its first key's shard in its region, as Java does.

**Effect.** Without routing, one node per region carries the coordination:
Ashburn2's event loop was about 95% busy at 1,024 clients per site (low
contention, AWS, 20 December). Routing also changes the fast path through
entry 1. Once entry 1 is fixed, it only spreads the coordination, as in
Java.

**Fix.** Turn routing on by default for Accord, once entry 1 is fixed.

## 3. Execution at the replicas — intended

**Java.** The coordinator reads, computes the writes (`Txn.execute` in
`ExecuteTxn`) and sends them to the replicas. Execution at the replicas
(`ProtocolModifiers.executeAtReplica`, `replica_execution: ALL` in the
image) applies only to single-key writes (`mayExecuteAtReplica` requires
`SingleKey`). So Calvin transactions execute at their coordinator, or at
the designated replica (entry 4). Cassandra turns `SET f += 1` into an
automatic read (`TransactionStatement`).

**Go.** One-shot transactions are executed by every replica of their shards
(`oneshot.go`, `accordOneShot`: `sync` by default). A transaction is
one-shot unless it has a guard over the keys of several shards: in the
Calvin benchmark, every transaction without the invariant check, and the
single-partition ones with it. Each replica executes its shard's part once
the transaction is stable and the conflicting transactions with a lower
timestamp are executed there. With `sync`, it first exchanges `Ready` with
the replica at its position (its region, on AWS) in each other shard of the
transaction, as Tempo's `MStable`. The coordinator reads the results from a
nearby replica of each shard. The other transactions execute at the
coordinator (Figure 12 of the paper), or at the designated replica (entry
4). With `off`, every transaction executes as in Java.

**Effect.** The chain of a hot record runs at every replica, with no
wide-area delay between two transactions and no region that executes all
of them. In the simulation of the AWS deployment at ci = 0.01, 14–21% more
throughput than backlog execution and a p99 about 25% lower (6,018 against
5,008 tx/s at 800 clients per site); 1–4% more at ci = 0.0001. Details in
`DESIGN.md`, "One-shot transactions".

On AWS (21 December, image 37c7e9e, same deployment and set-up as entry 4's
AWS runs, clients to their closest replica): at ci = 0.01, 13–20% more
throughput than backlog execution from 128 clients per site (2,708 tx/s at
256, 4,379 at 512, 7,827 at 1,024, 14,726 at 2,048, against 5,167 for
Java's peak), worst-site medians 16–27% lower; at ci = 0.0001, 0.3–4.4% more
(38,047 tx/s at 2,048 clients per site). The barrier costs 2–8 ms on average
at ci = 0.01. No transaction failed.

## 4. Who executes a contended transaction (backlog execution) — same idea, simpler rule

**Java.** The image turns on backlog execution:

```yaml
coordinator_backlog_execution: DESIGNATED
coordinator_backlog_execution_multi_key: true
coordinator_backlog_execution_follow: true
coordinator_backlog_execution_follow_delegation: PRECEDENCE
relay_remote_apply: true
```

(accord-core: `ProtocolModifiers.CoordinatorBacklogExecution`,
`local/cfk/ExecuteTxnBacklog`; the default in accord-core is `ON_RECOVERY`).
A designated replica of a transaction's home key executes it on behalf of its
original coordinator once it is ready to execute, if that coordinator is not
nearby. With `follow`, every replica records for each key the replica that
executed the latest transaction there (its chain). A coordinator whose read
must wait learns from the replies where the chains of its keys execute
(`WaitingWithOwners`, for chains active in the last second), picks one data
centre by `PRECEDENCE` (Cassandra gives no `executionPreference`, so the one
with the lowest node id), and delegates the transaction to the designated
replica there (`BacklogDelegate`), unless that is its own data centre. Where
chains meet, they settle in the preferred data centre, so under contention
they tend to gather there. Multi-key transactions are included. With
`relay_remote_apply`, it sends one Apply per remote region, which that
region's designated replica relays. The executing replica reads, computes
the writes and sends Apply, as a coordinator does, so this works for any
transaction, including ones whose writes depend on reads elsewhere (the
invariant check).

**Go (`backlog.go`).** Since the one-shot path (entry 3, on by default),
backlog execution applies only to the transactions that are not one-shot:
in the Calvin benchmark, the two-partition ones with the invariant check.
The figures below were measured with the one-shot path off.

Each key has a designated replica: by default the replica at position 0 of
its shard (on AWS, the position of a replica in its
shard is its region, and position 0 is Singapore), so every contended chain
executes in one data centre, which is where Java's chains settle. The
coordinator reads from nearby replicas as before; a replica that must wait
answers `ReadWait` with the transaction's key that has the most transactions
queued before it, and their number. If one shard has at least 2 queued, the
coordinator delegates the transaction (`Delegate`, with the values already
read) to that key's designated replica, unless it is nearby (round trip
below 10 ms). The designated replica reads the other shards near it,
computes the writes, sends Apply, and returns the reply (`Result`). Options:
`accordBacklog` = a position, `hash` (designated replica chosen by hashing
the key, like Java's `HASHED`), or `off`.

**Remaining differences.**

- The data centre is fixed by configuration, not learnt from the chains
  (`follow`). Java moves a chain only when a delegated executor runs it; Go
  sends every contended transaction to the fixed data centre at once.
- Java delegates whenever a read must wait; Go only behind a queue of at
  least 2. Behind a single transaction, the trip to the designated replica
  costs more than it saves: with a threshold of 1, the simulation below
  delegated 6% of the transactions at ci = 0.0001, and Singapore's p99 rose
  from 662 to 881 ms.
- No claims (`BacklogClaim`), no lingering, no `relay_remote_apply`, and no
  fallback if the designated replica fails (as for recovery, entry 9).

**Effect.** Before, each transaction was executed by its own coordinator
(Figure 12). On a hot record, consecutive transactions usually came from
different regions, so each step of the chain cost a one-way delay between
two regions, about 73 ms on average, and the coordinator waited for every
shard's reads before writing, which tied the chains of two-partition
transactions together. On AWS at ci = 0.01 (300 hot records), Go levelled
off at about 2,000 tx/s (2,218 at 2,048 clients per site), against 5,167 for
Java.

On AWS (21 December, image 46c38f0, 15 m5.4xlarge in 5 regions, 1M records
per partition, clients to their closest replica), at ci = 0.01 and position
0: 2,334 tx/s at 256 clients per site, 3,775 at 512, 6,539 at 1,024 and
12,345 at 2,048, worst-site p99 1.1–1.8 s (before: 1.6–6.8 s). At position 2
(Ashburn, the most central region): 2–16% more at every point (14,289 tx/s
at 2,048), medians 15–20% lower under load. At ci = 0.0001 it costs
0.3–1.7% of the throughput (36,455 tx/s at 2,048 clients per site), with the
same medians. No transaction failed.

The in-process simulation of the AWS deployment (`wan_test.go`: 15
replicas, the one-way delays of the model between them, closed-loop Calvin
clients, client routing, 20 s measured) gives at ci = 0.01:

| Clients per site | off | hash | position 0 (Singapore) | position 2 (Ashburn) |
|---|---|---|---|---|
| 200 | 1,595 | 1,963 | | 2,154 (threshold 1) |
| 400 | 1,660 | 2,907 | 3,138 (threshold 1) | 3,313 |
| 800 | 1,572 | 2,953 | 5,301 (threshold 1) | 5,693 |

At 800 clients the test uses the 12 cores of the machine, so the fixed
positions are lower bounds. `hash` levels off near 3,000 tx/s: a
two-partition transaction whose hot records are designated in two different
regions costs their chains two one-way delays. Without routing, at 800
clients per site: 1,615 (off), 5,060 (position 0), 5,749 (position 2). At
ci = 0.0001 (200 clients per site) backlog execution costs nothing: 5,213
tx/s off, 5,200 at position 2, same latencies. The off column matches AWS
(1,621 tx/s at 256 clients per site with routing).

## 5. Which replica a coordinator reads from — same rule, static in Go

**Java.** With `topology_sorter_proximity: LINK_LATENCY`, a node ranks
itself first, then its region, then the other replicas by the round trip
measured every second (`link_latency_probe_interval`). The ranking follows
the network as it changes.

**Go.** `orderPeers` ranks the peers once, at start-up, by the smallest
round trip of the beacons (`replica.MinLatencies`). Before def6803 it used
swiftpaxos's `ComputeClosestPeers`, whose average was distorted by beacon
replies lost or late under load, so reads crossed continents (AWS, 20
December, first run).

**Effect.** None on a stable network: both read in the coordinator's region.

## 6. Deadline-ordered delivery of PreAccepts — same rule, static in Go

**Java.** `LinkLatencyPreAcceptPenalty`
(`service/accord/execution/deadline/`): a contended PreAccept is held until
`t0 + Y`, where Y is the largest one-way delay from any region, taken from
the link-latency probes (updated every second), and held PreAccepts are
released in `t0` order. The contention window is 100 ms and the hold at most
200 ms.

**Go.** `deadline.go`: the same rule, with Y computed once, at start-up,
from the beacons. A held PreAccept is dropped if its transaction has been
forgotten meanwhile.

**Effect.** An A/B on AWS (20 December) found no effect on throughput at
high contention.

## 7. Threads and CPU — intended

Java spreads a node's work over many command stores and executor threads
(the tuned configuration uses 16 queues), plus the journal, compaction and
the JVM's garbage collector. In Go, each replica handles every message in
one event-loop goroutine, so it uses at most one core; messages are encoded
in each peer's flusher goroutine.

## 8. Durability — intended

Java writes every command to its journal (`AccordJournal`) and compacts it.
Go keeps everything in memory and writes nothing to disk.

## 9. Recovery, ballots, epochs, topology changes — intended

Java implements recovery and invalidation (`Recover`, `BeginRecovery`),
ballots, epochs and topology changes. Go runs ballot 0 only, has no recovery,
and has a fixed topology: a crashed coordinator leaves its transactions
blocked. Safety arguments that depend on recovery, such as the one behind
entry 1, do not constrain the toy.

## 10. Forgetting executed transactions — intended

Java cleans up through durability rounds and sync points. Go sends `Forget`
batches to every replica every 10 ms, once a transaction is executed
everywhere, and remembers forgotten identifiers for 15 to 30 s. Not compared
in detail.

## 11. Ephemeral reads — intended

Java has ephemeral reads for single-key read-only transactions. Go does not
implement them. The Calvin benchmark has none.

## 12. Transaction language — intended

Java takes CQL transactions (`BEGIN TRANSACTION` with `LET`, `IF` and
`UPDATE`). Go takes a list of single-key commands (`GET`, `PUT`, `INCR`,
`UPDATE`, `DELETE`) and a guard on the whole transaction (`GUARD`, the
Calvin constraint check). `SCAN` is not supported.

## 13. Placement of keys on shards — intended

Java places keys by token range (the murmur3 partitioner in the Calvin
benchmark), with one replica per region for each range. Go puts key `k` on
shard `k mod #shards`, and shard `s` is made of replicas `s*k .. s*k+k-1`,
one per region as cassandra-evaluation starts them. The Calvin workload uses
a matching partitioner for each, so in both a single-partition transaction
is on one shard.

## 14. Timestamps — same

Both use a hybrid logical clock that never returns the same timestamp twice
(`Node.uniqueNow` in Java, `uniqueAtLeast` in Go), and move past every
timestamp they receive.
