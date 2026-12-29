# kervan-kv

A replicated key-value store in Java 21, built on the Raft consensus algorithm.
It is written from the Raft paper (Ongaro and Ousterhout, "In Search of an
Understandable Consensus Algorithm", 2014) with no frameworks and no runtime
dependencies: just the JDK and JUnit for tests.

The goal is a small codebase where every Raft rule can be found in one place and
every test is deterministic, so a failing run can be replayed from its seed.

## Status

Early. See [ROADMAP.md](ROADMAP.md) for what exists and what comes next.

## Build

Requires JDK 21 and Maven 3.9+.

```sh
mvn -B verify
```

## Layout

```
io.kervan.kv              commands, their binary encoding, the key-value state machine
io.kervan.raft            RaftNode, messages, election timer, vote counting, replication
io.kervan.raft.storage    Raft log and persistent term/vote, in memory and on disk
io.kervan.sim             discrete event simulation and an unreliable simulated network
```

The state machine is a plain `HashMap` behind `StateMachine.apply(index, command)`.
It insists on receiving log indexes in order with no gaps: a replica that skips or
replays an entry is a bug in the layer above, and failing loudly is cheaper than
debugging two replicas that quietly diverged. PUT and DELETE return the previous
value, which costs nothing here and lets clients check what their write did.

Each piece of storage has an in-memory and a file implementation behind one
interface, and both run the same contract tests. Simulations use the in-memory
ones; a simulated crash keeps the object and drops everything else, which is the
same thing a real crash does to a synced file. How the files survive crashes is
described in [docs/design.md](docs/design.md).

## Simulation

`RaftNode` never reads the clock, starts a thread or opens a socket. It gets a
`Scheduler` for timers and a `Transport` for messages, and reacts to one event at
a time. The tests plug in `Simulation`, a discrete event loop with a virtual
clock, and `SimNetwork`, which drops, delays, reorders and partitions messages.
All randomness, including each node's election timeouts, comes from one seed, so
any failing test can be replayed exactly; ten simulated seconds of a five-node
cluster take a few milliseconds of real time.

`SimCluster` (in the tests) checks three of the paper's safety properties after
every simulated event: Election Safety (it remembers the leader of each term and
fails as soon as a second node leads the same term), that no two nodes ever
report different entries at a committed index, and Leader Completeness (a leader
of a later term holds every committed entry). At the end of a run it replays the
committed log into a fresh state machine and compares it with every replica,
which is State Machine Safety. The chaos tests run five nodes
through random partitions, node isolation, crashes and restarts with 20% message
loss; the replication variant keeps proposing to every node that thinks it
leads, so stale leaders on the minority side of a partition fill their logs with
entries that must later be thrown away.

Measured over 1000 seeds, five nodes, default timeouts (150-300 ms election,
50 ms heartbeat), 1-10 ms network delay, time until every node follows the
same leader:

| message loss | median | p99    | max    | needed more than one term |
|--------------|--------|--------|--------|---------------------------|
| 0%           | 188 ms | 286 ms | 415 ms | 0.9% of runs              |
| 20%          | 237 ms | 663 ms | 895 ms | 16.5% of runs             |

Time from `propose` on the leader until it counts the entry as committed, over
1000 seeds with 20 entries each (five nodes, same timeouts and delays):

| message loss | median | p99   | max    |
|--------------|--------|-------|--------|
| 0%           | 10 ms  | 16 ms | 19 ms  |
| 20%          | 12 ms  | 61 ms | 150 ms |

Without loss a commit takes one round trip to the fastest two followers. With
loss, a request that goes missing is resent by the next heartbeat, 50 ms later,
which is where the tail comes from.

## Limitations

- There is no client API yet: commands enter through `RaftNode.propose`, and
  nothing reports their results back. The HTTP API is the next step.
- After an election, entries from earlier terms wait for the new leader's first
  own entry before they commit; the start-of-term no-op (section 8) comes with
  the client API.
- No leader leases: an isolated leader keeps believing it leads until it hears a
  higher term. That is safe because it will not be able to commit anything.
- Cluster membership is fixed at startup.

## License

MIT
