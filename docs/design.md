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

## Terms (5.1)

Every message carries the sender's term. `RaftNode.receive` compares it first:
a higher term means this node is behind, so it stores the new term with no vote
and becomes a follower, whatever role it had. Only then is the message itself
handled. A message from a lower term is answered with the current term and
otherwise ignored, which is how a stale leader or candidate learns it is stale.

## Leader election (5.2)

A follower that hears nothing from a leader for its election timeout becomes a
candidate: it increments its term, votes for itself (persisted before any
RequestVote goes out), and asks every peer for a vote. `ElectionTimer` draws each
timeout uniformly from `[electionTimeoutMin, electionTimeoutMax)`, 150-300 ms by
default. The spread is what makes split votes rare.

A node grants a vote when the request is for its current term, it has not voted
for someone else in that term, and the candidate's log is at least as up to date
as its own (5.4.1, below). Granting a vote resets the election timer; refusing
one does not, so a node with a stale log cannot hold back the rest of the cluster.

`VoteTally` counts distinct voters, including the candidate itself. With a
majority the candidate becomes leader and sends heartbeats right away, then every
`heartbeatInterval`. A candidate that receives a heartbeat from a leader of its
own term gives up and follows it. Votes from earlier terms are ignored, because a
reply only counts if its term matches the candidate's current term.

A single-node cluster is a majority of itself and becomes leader on its first
timeout without sending anything.

## Election restriction (5.4.1)

A voter compares the last entry of its log with the candidate's. The log whose
last entry has the higher term is more up to date; if the terms are equal, the
longer log is. This guarantees that the winner holds every committed entry,
because a committed entry is on a majority and the winner needs a majority too.
The check is in `RaftNode.candidateLogIsUpToDate`; it only becomes visible once
the log carries entries, but it is enforced from the start.

## AppendEntries on the follower (5.3)

A leader sends `AppendEntries` with the index and term of the entry just before
the new ones (`prevLogIndex`, `prevLogTerm`), the entries, and its commit index.
An empty request is the heartbeat; it runs the same checks.

The follower rejects the request if its log has no entry at `prevLogIndex` with
`prevLogTerm`. This is the consistency check behind the Log Matching Property:
if two logs share an entry with the same index and term, they are identical up
to it, so a follower that accepts a request knows its prefix equals the leader's.

If the check passes, `RaftLog.merge` adds the entries. Entries already present
with the same term are left alone; at the first entry whose term differs, the
follower's entry and everything after it are removed. A suffix that does not
conflict is never removed, because requests can arrive out of order: a delayed
request carrying entries 1-2 must not erase entries 3-4 that a later request
already wrote. `merge` refuses outright to remove a committed entry, since that
would mean the Leader Completeness Property is broken somewhere.

The reply on success carries `matchIndex = prevLogIndex + entries.size()`, the
last index the leader has actually vouched for; a follower with a longer log does
not report its extra entries, which may well be stale. The follower's commit
index becomes `min(leaderCommit, matchIndex)`, and never goes down, because the
leader's commit index only covers entries it has checked.

On rejection the follower suggests where the leader should retry
(`conflictIndex`). If its log is too short, that is its last index plus one. If
the term at `prevLogIndex` differs, it is the first index of that term in the
follower's log: every entry of a conflicting term will be replaced anyway, so the
leader can skip the whole term in one round trip instead of backing up one entry
per request. This is the optimization sketched at the end of 5.3.

## Replication on the leader (5.3)

`Replicator` holds the leader's two numbers per follower from Figure 2:
`nextIndex`, the next entry to send, and `matchIndex`, the highest entry known to
be on that follower. It is created when a node wins an election and dropped when
it steps down, so its state never leaks into another term. Every `nextIndex`
starts just past the leader's last entry, and every `matchIndex` at 0.

`RaftNode.propose` appends the command to the leader's own log (durably, before
anyone else sees it) and sends every follower an AppendEntries with whatever lies
between its `nextIndex` and the end of the log, at most `MAX_BATCH` (64) entries.
Heartbeats are the same message, so a lost request is retried within one
heartbeat interval without separate retry timers.

A successful reply raises `matchIndex` and moves `nextIndex` past it; if the
follower is still behind, the next batch goes out at once. A rejection moves
`nextIndex` back to the follower's `conflictIndex` and retries at once. Replies
can be duplicated or arrive out of order, so `matchIndex` only grows, `nextIndex`
never falls to or below it, and a rejection that points at or past the current
`nextIndex` answers an older request and is ignored.

The leader sends from `nextIndex` and does not advance it until a reply comes
back. Several requests in flight may therefore carry the same entries; followers
merge them idempotently. Pipelining would save that bandwidth at the cost of
more state, and has not been needed so far.

## Commitment (5.3, 5.4.2)

An entry is committed once the leader that created it has stored it on a
majority. `Replicator.majorityMatchIndex` sorts the `matchIndex` values together
with the leader's own last index and takes the median: that index is on at least
`n / 2 + 1` servers. Committing an entry commits every entry before it.

The leader only moves its commit index to such an index if the entry there is
from its current term. Figure 8 of the paper shows why counting replicas is not
enough for older entries: an entry from term 2 can sit on a majority and still
be overwritten by a leader of term 3 that never saw it, because that leader can
win votes from servers whose last term is 3. Once an entry of the current term is
on a majority, any future leader must have it (5.4.1), and with it every entry
before it, so older entries become committed indirectly.

A consequence: after an election, entries left over from earlier terms are not
committed until the new leader commits something of its own. Section 8 has the
leader append a no-op at the start of its term to do that; it comes with the
client API, which also needs it for reads.

Followers learn the commit index from `leaderCommit` on the next AppendEntries.
The commit index is volatile and starts at 0 after a restart; a restarted node
learns it again from the leader.

## Applying committed entries (5.3, 5.4.3)

When a node's commit index moves, `RaftNode` passes the newly committed entries
to the `StateMachine` in log order, before it handles the next event. Applying
happens on every node, leader and followers alike; a follower that holds entries
past its commit index does not apply them, because they may still be replaced.

State Machine Safety follows from the properties above: committed entries never
change and are the same on every node, and each node applies them in index
order, so every replica that has applied index `i` is in the same state.
`KvStateMachine` checks that indexes arrive without gaps, which turns a mistake
here into an exception instead of two quietly different replicas.

The state machine lives in memory and is rebuilt after a restart: the commit
index starts at 0, the leader's next AppendEntries brings it forward, and the
node replays its log from index 1. That replay grows with the log, which is what
snapshots (section 7) will cut short.
