package io.kervan.raft;

import io.kervan.raft.storage.PersistentState;
import io.kervan.raft.storage.RaftLog;
import java.util.List;
import java.util.Objects;
import java.util.Random;

/**
 * One Raft server. It reacts to two kinds of events, incoming messages and its own
 * timers, and is single-threaded: the caller must not deliver events concurrently.
 * Storage, timing and the network are passed in, so the same code runs against
 * real files and sockets or entirely in memory under a simulation.
 */
public final class RaftNode {

    private final String id;
    private final List<String> peers;
    private final PersistentState state;
    private final RaftLog log;
    private final Transport transport;
    private final Scheduler scheduler;
    private final RaftConfig config;
    private final ElectionTimer electionTimer;

    private Role role = Role.FOLLOWER;
    private String leaderId;
    private VoteTally tally;
    private Scheduler.Cancellable heartbeats;
    private long commitIndex;
    private boolean running;

    public RaftNode(String id, List<String> cluster, PersistentState state, RaftLog log,
            Transport transport, Scheduler scheduler, Random random, RaftConfig config) {
        if (!cluster.contains(id)) {
            throw new IllegalArgumentException(id + " is not a member of " + cluster);
        }
        this.id = id;
        this.peers = cluster.stream().filter(member -> !member.equals(id)).toList();
        this.state = Objects.requireNonNull(state);
        this.log = Objects.requireNonNull(log);
        this.transport = Objects.requireNonNull(transport);
        this.scheduler = Objects.requireNonNull(scheduler);
        this.config = Objects.requireNonNull(config);
        this.electionTimer = new ElectionTimer(scheduler, random, config, this::startElection);
    }

    /** Starts as a follower, which is how every server begins, including after a restart (5.2). */
    public void start() {
        running = true;
        electionTimer.reset();
    }

    /** Stops all timers and ignores further messages, as if the process had died. */
    public void stop() {
        running = false;
        electionTimer.stop();
        stopHeartbeats();
    }

    public void receive(Message message) {
        if (!running) {
            return;
        }
        if (message.term() > state.currentTerm()) {
            stepDown(message.term());
        }
        switch (message) {
            case Message.RequestVote request -> onRequestVote(request);
            case Message.VoteReply reply -> onVoteReply(reply);
            case Message.AppendEntries request -> onAppendEntries(request);
            case Message.AppendEntriesReply ignored -> {
                // Only the term matters until the leader tracks its followers.
            }
        }
    }

    private void startElection() {
        role = Role.CANDIDATE;
        leaderId = null;
        long term = state.currentTerm() + 1;
        state.save(term, id);
        tally = new VoteTally(peers.size() + 1, id);
        electionTimer.reset();
        if (tally.hasMajority()) {
            becomeLeader();
            return;
        }
        var request = new Message.RequestVote(term, id, log.lastIndex(), log.lastTerm());
        for (String peer : peers) {
            transport.send(peer, request);
        }
    }

    private void onRequestVote(Message.RequestVote request) {
        long term = state.currentTerm();
        boolean granted = request.term() == term
                && (state.votedFor() == null || state.votedFor().equals(request.from()))
                && candidateLogIsUpToDate(request);
        if (granted) {
            state.save(term, request.from());
            electionTimer.reset();
        }
        transport.send(request.from(), new Message.VoteReply(term, id, granted));
    }

    /** Election restriction (5.4.1): compare last terms first, then log lengths. */
    private boolean candidateLogIsUpToDate(Message.RequestVote request) {
        if (request.lastLogTerm() != log.lastTerm()) {
            return request.lastLogTerm() > log.lastTerm();
        }
        return request.lastLogIndex() >= log.lastIndex();
    }

    private void onVoteReply(Message.VoteReply reply) {
        if (role != Role.CANDIDATE || reply.term() != state.currentTerm() || !reply.granted()) {
            return;
        }
        tally.record(reply.from());
        if (tally.hasMajority()) {
            becomeLeader();
        }
    }

    private void onAppendEntries(Message.AppendEntries request) {
        long term = state.currentTerm();
        if (request.term() < term) {
            transport.send(request.from(), Message.AppendEntriesReply.rejected(term, id, 0));
            return;
        }
        // A candidate that hears from the leader of its own term gives up (5.2).
        role = Role.FOLLOWER;
        tally = null;
        leaderId = request.from();
        electionTimer.reset();

        long prev = request.prevLogIndex();
        if (prev > log.lastIndex()) {
            transport.send(request.from(), Message.AppendEntriesReply.rejected(term, id, log.lastIndex() + 1));
            return;
        }
        if (log.termAt(prev) != request.prevLogTerm()) {
            transport.send(request.from(), Message.AppendEntriesReply.rejected(term, id, firstIndexOfTermAt(prev)));
            return;
        }
        log.merge(request.entries(), commitIndex);
        long lastNew = prev + request.entries().size();
        commitIndex = Math.max(commitIndex, Math.min(request.leaderCommit(), lastNew));
        transport.send(request.from(), Message.AppendEntriesReply.accepted(term, id, lastNew));
    }

    /**
     * The first index of the run of entries that share the term at {@code index}.
     * Committed entries match the leader, so the search stops above the commit index.
     */
    private long firstIndexOfTermAt(long index) {
        long term = log.termAt(index);
        long first = index;
        while (first - 1 > commitIndex && log.termAt(first - 1) == term) {
            first--;
        }
        return first;
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        tally = null;
        electionTimer.stop();
        sendHeartbeats();
    }

    private void sendHeartbeats() {
        var heartbeat = new Message.AppendEntries(state.currentTerm(), id, log.lastIndex(), log.lastTerm(),
                List.of(), commitIndex);
        for (String peer : peers) {
            transport.send(peer, heartbeat);
        }
        heartbeats = scheduler.schedule(config.heartbeatInterval(), this::sendHeartbeats);
    }

    /** Any message from a newer term turns the node into a follower of that term (5.1). */
    private void stepDown(long newTerm) {
        state.save(newTerm, null);
        if (role == Role.LEADER) {
            stopHeartbeats();
            electionTimer.reset();
        }
        role = Role.FOLLOWER;
        leaderId = null;
        tally = null;
    }

    private void stopHeartbeats() {
        if (heartbeats != null) {
            heartbeats.cancel();
            heartbeats = null;
        }
    }

    public String id() {
        return id;
    }

    public Role role() {
        return role;
    }

    public long currentTerm() {
        return state.currentTerm();
    }

    /** The leader this node currently follows, itself if it leads, or null if unknown. */
    public String leaderId() {
        return leaderId;
    }

    /** Highest log index known to be committed. Volatile state: it starts at 0 after a restart. */
    public long commitIndex() {
        return commitIndex;
    }

    public boolean isRunning() {
        return running;
    }
}
