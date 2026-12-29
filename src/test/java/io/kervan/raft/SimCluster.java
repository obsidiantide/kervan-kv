package io.kervan.raft;

import static org.junit.jupiter.api.Assertions.fail;

import io.kervan.kv.Command;
import io.kervan.kv.KvStateMachine;
import io.kervan.raft.storage.LogEntry;
import io.kervan.raft.storage.MemoryLog;
import io.kervan.raft.storage.MemoryPersistentState;
import io.kervan.raft.storage.PersistentState;
import io.kervan.raft.storage.RaftLog;
import io.kervan.sim.SimNetwork;
import io.kervan.sim.Simulation;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;

/**
 * A cluster of in-memory nodes on a simulated network. After every simulated
 * event it checks, over the whole run:
 * <ul>
 *   <li>Election Safety: at most one leader per term;</li>
 *   <li>committed entries agree: no two nodes ever report different entries at a
 *       committed index, which is what State Machine Safety rests on;</li>
 *   <li>Leader Completeness: a leader of a later term holds every committed entry;</li>
 *   <li>every replica has applied exactly its committed prefix.</li>
 * </ul>
 * {@link #checkStateMachines()} adds State Machine Safety on demand.
 */
final class SimCluster {

    final Simulation sim;
    final SimNetwork network;
    final List<String> ids;
    private final RaftConfig config;
    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<String, PersistentState> states = new HashMap<>();
    private final Map<String, RaftLog> logs = new HashMap<>();
    private final Map<String, KvStateMachine> stateMachines = new HashMap<>();
    private final Map<Long, String> leaderOfTerm = new HashMap<>();
    private final Map<Long, LogEntry> committed = new HashMap<>();
    /** For each committed index, the lowest term in which some node was seen to know it was committed. */
    private final Map<Long, Long> committedBy = new HashMap<>();
    private final Map<String, Long> checkedUpTo = new HashMap<>();

    SimCluster(int size, long seed) {
        this(size, seed, RaftConfig.DEFAULT);
    }

    SimCluster(int size, long seed, RaftConfig config) {
        this.sim = new Simulation(seed);
        this.network = new SimNetwork(sim);
        this.config = config;
        var names = new ArrayList<String>();
        for (int i = 1; i <= size; i++) {
            names.add("n" + i);
        }
        this.ids = List.copyOf(names);
        for (String id : ids) {
            states.put(id, new MemoryPersistentState());
            logs.put(id, new MemoryLog());
            boot(id);
        }
        sim.afterEach(this::checkElectionSafety);
        sim.afterEach(this::checkCommittedEntries);
    }

    private void boot(String id) {
        // The state machine is volatile: a restarted process rebuilds it from the log.
        stateMachines.put(id, new KvStateMachine());
        var node = new RaftNode(id, ids, states.get(id), logs.get(id), stateMachines.get(id),
                network.transport(id), sim, new Random(sim.random().nextLong()), config);
        nodes.put(id, node);
        checkedUpTo.put(id, 0L);
        network.register(id, node::receive);
        node.start();
    }

    RaftNode node(String id) {
        return nodes.get(id);
    }

    RaftLog log(String id) {
        return logs.get(id);
    }

    /** Kills the process: timers stop, in-flight messages to it are lost, storage survives. */
    void crash(String id) {
        nodes.get(id).stop();
        network.unregister(id);
    }

    /** Starts a fresh process on the surviving storage. */
    void restart(String id) {
        boot(id);
    }

    List<RaftNode> leaders() {
        return nodes.values().stream()
                .filter(n -> n.isRunning() && n.role() == Role.LEADER)
                .toList();
    }

    /** The leader with the highest term among running nodes, if any. */
    Optional<RaftNode> newestLeader() {
        return leaders().stream().max((a, b) -> Long.compare(a.currentTerm(), b.currentTerm()));
    }

    /**
     * True once a leader exists that every running node it can reach agrees on, and
     * no other running node claims leadership in the same or a higher term.
     */
    boolean hasStableLeader() {
        var leader = newestLeader();
        if (leader.isEmpty()) {
            return false;
        }
        for (RaftNode node : nodes.values()) {
            if (!node.isRunning() || !network.connected(node.id(), leader.get().id())) {
                continue;
            }
            if (!leader.get().id().equals(node.leaderId())
                    || node.currentTerm() != leader.get().currentTerm()) {
                return false;
            }
        }
        return true;
    }

    private void checkElectionSafety() {
        for (RaftNode leader : leaders()) {
            String previous = leaderOfTerm.putIfAbsent(leader.currentTerm(), leader.id());
            if (previous != null && !previous.equals(leader.id())) {
                fail("two leaders in term " + leader.currentTerm() + ": " + previous + " and "
                        + leader.id() + " at t=" + sim.now());
            }
        }
    }

    private void checkCommittedEntries() {
        for (RaftNode node : nodes.values()) {
            if (!node.isRunning()) {
                continue;
            }
            RaftLog log = logs.get(node.id());
            for (long i = checkedUpTo.get(node.id()) + 1; i <= node.commitIndex(); i++) {
                LogEntry entry = log.get(i);
                LogEntry previous = committed.putIfAbsent(i, entry);
                if (previous != null && !previous.equals(entry)) {
                    fail("index " + i + " committed as " + previous + " but " + node.id() + " has "
                            + entry + " at t=" + sim.now());
                }
                committedBy.merge(i, node.currentTerm(), Math::min);
            }
            checkedUpTo.put(node.id(), node.commitIndex());
            if (stateMachines.get(node.id()).lastApplied() != node.commitIndex()) {
                fail(node.id() + " applied " + stateMachines.get(node.id()).lastApplied() + " of "
                        + node.commitIndex() + " committed entries at t=" + sim.now());
            }
        }
        for (RaftNode leader : leaders()) {
            RaftLog log = logs.get(leader.id());
            committedBy.forEach((index, term) -> {
                if (leader.currentTerm() > term
                        && (index > log.lastIndex() || !log.get(index).equals(committed.get(index)))) {
                    fail("leader " + leader.id() + " of term " + leader.currentTerm()
                            + " lacks committed index " + index + " at t=" + sim.now());
                }
            });
        }
    }

    /**
     * State Machine Safety: compares every running replica with a fresh state machine
     * fed the committed entries in order. Too slow to run after every event.
     */
    void checkStateMachines() {
        // A leader commits inside propose(), which is not a simulated event.
        checkCommittedEntries();
        for (RaftNode node : nodes.values()) {
            if (!node.isRunning()) {
                continue;
            }
            KvStateMachine replica = stateMachines.get(node.id());
            var reference = new KvStateMachine();
            for (long i = 1; i <= node.commitIndex(); i++) {
                reference.apply(i, committed.get(i).command());
            }
            if (!reference.contents().equals(replica.contents())) {
                fail(node.id() + " diverged from the committed log after " + node.commitIndex() + " entries");
            }
        }
    }

    KvStateMachine stateMachine(String id) {
        return stateMachines.get(id);
    }

    /** Proposes to the newest leader, if there is one. */
    OptionalLong propose(Command command) {
        return newestLeader().map(leader -> leader.propose(command)).orElse(OptionalLong.empty());
    }

    /** Highest index known committed by any running node. */
    long maxCommitIndex() {
        return nodes.values().stream().filter(RaftNode::isRunning)
                .mapToLong(RaftNode::commitIndex).max().orElse(0);
    }

    /** True when every running node has committed through {@code index}. Agreement is checked after every event. */
    boolean allCommitted(long index) {
        for (RaftNode node : nodes.values()) {
            if (node.isRunning() && node.commitIndex() < index) {
                return false;
            }
        }
        return true;
    }

    Map<Long, LogEntry> committedEntries() {
        return committed;
    }

    int termsWithLeader() {
        return leaderOfTerm.size();
    }
}
