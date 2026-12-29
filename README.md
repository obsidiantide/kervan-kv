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
src/main/java/io/kervan/   production code
src/test/java/io/kervan/   tests (JUnit 5)
docs/                      design notes
```

## License

MIT
