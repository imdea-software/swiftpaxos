# Differences between the Go toy and the Java implementation

This file lists where `accord/` (the Go toy) behaves differently from the
Java implementation that the benchmarks compare it with. Keep it up to date:
when either side changes, or when a measurement reveals a difference, add or
amend an entry.

Each entry gives the Java behaviour with a pointer into the code, the Go
behaviour, what it changes in the benchmarks, and a status:

- **same**: no difference that matters for the benchmarks;
- **intended**: a deliberate simplification of the toy;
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
- Go: branch `accord` at bba26e7.
- Benchmark: the Calvin micro-benchmark of cassandra-evaluation
  (`calvin_ubench.sh`): 10 records per transaction, 10% of them on two
  partitions, 3 partitions per region, 5 regions.

## Summary

| # | Topic | Status |
|---|---|---|
| 1 | Privileged-coordinator fast path (§B.1) | to fix |
| 2 | Which replica coordinates (client routing) | to fix (option exists, off by default) |
| 3 | Execution at the replicas | same for Calvin |
| 4 | Who executes a contended transaction (backlog execution) | to fix |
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

## 3. Execution at the replicas — same for Calvin

**Java.** The coordinator reads, computes the writes (`Txn.execute` in
`ExecuteTxn`) and sends them to the replicas. Execution at the replicas
(`ProtocolModifiers.executeAtReplica`, `replica_execution: ALL` in the
image) applies only to single-key writes (`mayExecuteAtReplica` requires
`SingleKey`). So Calvin transactions execute at their coordinator. Cassandra
turns `SET f += 1` into an automatic read (`TransactionStatement`).

**Go.** Always at the coordinator (Figure 12 of the paper): it reads each
shard at one replica, computes the writes and sends `Apply`.

## 4. Who executes a contended transaction (backlog execution) — to fix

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
nearby. Having executed a transaction, it also takes over the transactions
queued behind it on its other keys, so a key's chain of conflicting
transactions executes in one region and the coordinators delegate to it.
Multi-key transactions are included. With `relay_remote_apply`, it sends one
Apply per remote region, which that region's designated replica relays. The
executing replica still reads, computes the writes and sends Apply, as a
coordinator does, so this works for any transaction, including ones whose
writes depend on reads elsewhere (the invariant check).

**Go.** Each transaction is executed by its own coordinator (Figure 12). On a
hot record, a transaction's read waits for the previous transaction's writes,
which its coordinator sent only once its own reads were back. Consecutive
transactions on a hot record usually come from coordinators in different
regions, so each one costs a one-way delay between two regions, about 73 ms
on average. The coordinator also waits for every shard's reads before it
sends any write, which ties together the queues of the hot records of a
two-partition transaction.

**Effect.** At ci = 0.01 (300 hot records), Go levels off at about 2,000
tx/s from 256 clients per site (2,218 at 2,048), with its event loops 3–7%
busy and reads waiting 1.6–2 s for earlier transactions on their hot record.
Java reaches 5,167 tx/s. A simulation of execution at the coordinator gives
Go's ceiling, between 2,000 and 2,500 tx/s, and near 4,000 without
two-partition transactions (cassandra-evaluation,
`results/aws_20261220_goaccord2/chain_sim.py`). Backlog execution replaces
the 73 ms per transaction by a delay within one region, which explains how
Java gets past both bounds.

**Fix.** Implement backlog execution: a designated replica per key (for
instance the replica of the key's shard in one fixed region) executes the
transactions queued on it. It keeps execution at a coordinator, so it does
not change the guarantees.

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
