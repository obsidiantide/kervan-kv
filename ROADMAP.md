# Roadmap

- [x] Maven skeleton, CI on JDK 21
- [x] In-memory state machine: PUT, GET, DELETE
- [x] Raft log and persistent state (currentTerm, votedFor) on disk
- [x] Leader election with randomized timeouts over a simulated network
      (drop, delay, partition; deterministic with a seed)
- [x] Log replication and commit index; committed entries applied to the state machine
- [ ] Client API over HTTP (`com.sun.net.httpserver`) that redirects to the leader
- [ ] Snapshots and log compaction
- [ ] Randomized test that checks linearizability of a small client history
