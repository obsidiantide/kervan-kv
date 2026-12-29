# Roadmap

- [x] Maven skeleton, CI on JDK 21
- [ ] In-memory state machine: PUT, GET, DELETE
- [ ] Raft log and persistent state (currentTerm, votedFor) on disk
- [ ] Leader election with randomized timeouts over a simulated network
      (drop, delay, partition; deterministic with a seed)
- [ ] Log replication and commit index
- [ ] Client API over HTTP (`com.sun.net.httpserver`) that redirects to the leader
- [ ] Snapshots and log compaction
- [ ] Randomized test that checks linearizability of a small client history
