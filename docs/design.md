# Design

This file maps each rule of Raft to the code that implements it. Section numbers
refer to the extended version of the Raft paper (Ongaro and Ousterhout, 2014).

## Persistent state (Figure 2)

Figure 2 lists three things a server keeps on stable storage and updates before
it responds to any RPC: `currentTerm`, `votedFor` and the log.

**Term and vote** live in `FilePersistentState`. They are written together, as
one small file that is replaced on every change: write a temporary file, `fsync`
it, rename it over the old one, `fsync` the directory. A crash at any point leaves
either the old pair or the new one. Writing them separately would allow a crash
between the two writes to leave a new term next to the vote from the old term,
and the node could then vote a second time in the new term.

`PersistentState.checkTransition` refuses the two updates that would break
election safety even if the caller is wrong: a term going down, and a vote moving
from one candidate to another inside one term. Both implementations call it.

**The log** is `FileLog`: one append-only file of records, each with a length and
a CRC32. `append` and `truncateFrom` return only after `force`, so an entry the
node has acknowledged to a leader is on disk. On open the file is scanned from
the start, and the first record that is short or fails its checksum ends the log;
the file is truncated there. Because a record is acknowledged only after it is
synced, a damaged tail can only be a write that nobody was told about. A damaged
record in the middle of the file also ends the log at that point; the node then
looks like one that missed those entries, and the leader resends them (5.3).

Reads are served from an in-memory copy of the log. That bounds the log by memory,
which snapshots (section 7) will fix by discarding the compacted prefix.

Index 0 is a virtual entry with term 0, so the consistency check of the very first
AppendEntries needs no special case. Terms inside the log never decrease; the log
refuses an append that breaks this, since it can only come from a bug.
