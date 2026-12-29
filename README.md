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
io.kervan.kv     commands, their binary encoding, the key-value state machine
```

The state machine is a plain `HashMap` behind `StateMachine.apply(index, command)`.
It insists on receiving log indexes in order with no gaps: a replica that skips or
replays an entry is a bug in the layer above, and failing loudly is cheaper than
debugging two replicas that quietly diverged. PUT and DELETE return the previous
value, which costs nothing here and lets clients check what their write did.

## License

MIT
