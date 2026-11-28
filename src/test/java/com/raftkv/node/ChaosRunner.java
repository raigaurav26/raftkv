package com.raftkv.node;

import com.raftkv.core.NodeId;
import com.raftkv.core.Command;
import com.raftkv.core.LogEntry;
import com.raftkv.rpc.Envelope;
import com.raftkv.rpc.InstallSnapshot;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Runs a cluster through a seeded storm of faults and checks Raft's guarantees while it happens.
 *
 * <h2>What is checked</h2>
 * Continuously, from the Raft paper's figure 3:
 * <ul>
 *   <li><b>Election safety</b>: at most one leader per term.</li>
 *   <li><b>State machine safety</b>: no two nodes ever commit different entries at one index.</li>
 *   <li><b>Log matching</b>: logs that agree on an entry agree on everything before it.</li>
 *   <li><b>Leader completeness / durability</b>: every entry ever committed stays in every log
 *       that has not compacted it away, and nodes' states agree at the end.</li>
 * </ul>
 * Node-local sanity: terms never go backwards (even across crashes), commit and apply indexes only
 * move forward while a node is up, {@code snapshotIndex <= lastApplied <= commitIndex <= lastIndex}.
 * <p>
 * From a client's point of view: every write that was <b>acknowledged</b> is present on every node
 * at the end, and a read started after a write was acknowledged <b>never misses it</b>
 * (linearizability for writes to distinct keys).
 *
 * <h2>Liveness</h2>
 * After the storm everything is healed and restarted, and the cluster must elect a stable leader,
 * commit a final write on every node and end with identical state.
 *
 * <p>On failure the error names the profile and seed and lists the last events, so
 * {@code mvn test -Dtest=ChaosTest -Dchaos.seed=N} replays the exact run.
 */
final class ChaosRunner {

    private static final int MAX = RaftConfig.DEFAULT.electionTimeoutMax();

    private final ChaosProfile p;
    private final long seed;
    private final Path dir;
    private final Random rnd;
    private final TestCluster cluster;

    private final Deque<String> recent = new ArrayDeque<>();
    private int step;

    // statistics
    private long crashes, restarts, partitions, stalls, snapshotsSent;
    private long acked, notAcked, readsChecked;

    // client-visible history
    private final Map<String, String> acknowledged = new HashMap<>();
    private final List<String> violations = new ArrayList<>();
    private int writeCounter;

    // per-node memory for monotonicity checks
    private final Map<NodeId, Long> lastTerm = new HashMap<>();
    private final Map<NodeId, long[]> lastIndexes = new HashMap<>(); // {commitIndex, lastApplied} since last restart

    ChaosRunner(ChaosProfile profile, long seed, Path dir) {
        this.p = profile;
        this.seed = seed;
        this.dir = dir;
        this.rnd = new Random(seed * 0x9E3779B97F4A7C15L + 12345);
        RaftConfig config = RaftConfig.DEFAULT.withSnapshotThreshold(profile.snapshotThreshold());
        this.cluster = TestCluster.durable(profile.nodes(), seed, dir.resolve(profile.name() + "-" + seed), false, config);
    }

    ChaosReport run() {
        try {
            storm();
            recover();
            checkEverything();
            return report();
        } catch (AssertionError | RuntimeException e) {
            StringBuilder msg = new StringBuilder("chaos run failed: profile=" + p.name() + " seed=" + seed
                    + " at step " + step + "\n  " + e.getMessage() + "\n  last events:");
            for (String ev : recent) msg.append("\n    ").append(ev);
            msg.append("\n  state: ").append(cluster.describe());
            msg.append("\n  replay: mvn test -Dtest=ChaosTest -Dchaos.profile=").append(p.name())
                    .append(" -Dchaos.seed=").append(seed);
            throw new AssertionError(msg.toString(), e);
        } finally {
            cluster.closeFiles();
        }
    }

    // ------------------------------------------------------------ the storm

    private void storm() {
        cluster.network.dropIf(e -> {
            if (e.message() instanceof InstallSnapshot) snapshotsSent++;
            return false; // loss is injected per message below, so every fate is drawn from the seed
        });
        for (step = 1; step <= p.steps(); step++) {
            injectFaults();
            clientTraffic();
            tickNodes();
            deliverMessages();
            checkContinuously();
        }
    }

    private void injectFaults() {
        List<NodeId> ids = cluster.ids();
        if (p.crash() > 0 && cluster.down.size() < p.maxDown() && rnd.nextDouble() < p.crash()) {
            List<NodeId> up = cluster.upIds();
            NodeId victim = up.get(rnd.nextInt(up.size()));
            boolean torn = rnd.nextDouble() < p.tornWrite();
            cluster.crash(victim, torn);
            lastIndexes.remove(victim);
            crashes++;
            event("crash " + victim + (torn ? " (half-written record left on disk)" : ""));
        }
        if (!cluster.down.isEmpty() && rnd.nextDouble() < p.restart()) {
            List<NodeId> down = new ArrayList<>(cluster.down);
            Collections.sort(down);
            NodeId back = down.get(rnd.nextInt(down.size()));
            cluster.restart(back);
            restarts++;
            event("restart " + back);
        }
        if (rnd.nextDouble() < p.partition()) {
            partitions++;
            List<NodeId> shuffled = new ArrayList<>(ids);
            Collections.shuffle(shuffled, rnd);
            int cut = rnd.nextInt(shuffled.size()); // 0 heals
            if (cut == 0) {
                cluster.network.heal();
                cluster.network.dropIf(e -> {
                    if (e.message() instanceof InstallSnapshot) snapshotsSent++;
                    return false;
                });
                event("network healed");
            } else {
                cluster.network.partition(Set.copyOf(shuffled.subList(0, cut)), Set.copyOf(shuffled.subList(cut, shuffled.size())));
                event("partition " + shuffled.subList(0, cut) + " | " + shuffled.subList(cut, shuffled.size()));
            }
        }
    }

    private void clientTraffic() {
        for (RaftNode leader : List.copyOf(cluster.leaders())) {
            if (rnd.nextDouble() < p.writes()) {
                String key = "w" + (++writeCounter);
                String value = "v" + writeCounter + "@" + step;
                cluster.kv(leader.id()).put(key, value).whenComplete((previous, error) -> {
                    if (error == null) {
                        acknowledged.put(key, value);
                        acked++;
                    } else {
                        notAcked++;
                    }
                });
            }
            if (!acknowledged.isEmpty() && rnd.nextDouble() < p.reads()) {
                List<String> keys = new ArrayList<>(acknowledged.keySet());
                Collections.sort(keys);
                String key = keys.get(rnd.nextInt(keys.size()));
                String expected = acknowledged.get(key); // acknowledged before this read started
                int startedAt = step;
                cluster.kv(leader.id()).get(key).whenComplete((value, error) -> {
                    if (error != null) return; // refused or unknown; only answers are checked
                    readsChecked++;
                    if (!value.equals(Optional.of(expected))) {
                        violations.add("stale read: key " + key + " was acknowledged as '" + expected
                                + "' before the read started at step " + startedAt + " but the read returned " + value
                                + " (answered by " + leader.id() + ")");
                    }
                });
            }
        }
    }

    private void tickNodes() {
        for (RaftNode n : List.copyOf(cluster.nodes.values())) {
            if (p.clockStall() > 0 && rnd.nextDouble() < p.clockStall()) {
                stalls++;
                continue;
            }
            n.tick();
        }
    }

    private void deliverMessages() {
        int budget = Math.min(p.maxDeliveriesPerStep(), 1000);
        budget = p.maxDeliveriesPerStep() >= 1000 ? 1000 : rnd.nextInt(budget + 1);
        for (int i = 0; i < budget && cluster.network.inFlightCount() > 0; i++) {
            int index = rnd.nextInt(cluster.network.inFlightCount());
            double roll = rnd.nextDouble();
            if (roll < p.drop()) {
                cluster.network.dropAt(index);
            } else if (roll < p.drop() + p.duplicate()) {
                cluster.network.duplicateAt(index);
                cluster.network.deliverAt(index);
            } else {
                cluster.network.deliverAt(index);
            }
        }
    }

    // ------------------------------------------------------------ checks while it runs

    private void checkContinuously() {
        if (!violations.isEmpty()) throw new AssertionError(violations.get(0));
        cluster.assertElectionSafety();
        checkNodeLocalInvariants();
        if (step % 25 == 0) cluster.assertLogMatching();
        cluster.assertLeadersComplete();
    }

    private void checkNodeLocalInvariants() {
        for (RaftNode n : cluster.nodes.values()) {
            Long term = lastTerm.put(n.id(), n.term());
            if (term != null && n.term() < term) {
                throw new AssertionError(n.id() + " went back from term " + term + " to " + n.term());
            }
            if (n.snapshotIndex() > n.lastApplied() || n.lastApplied() > n.commitIndex()
                    || n.commitIndex() > n.log().lastIndex() || n.log().baseIndex() > n.snapshotIndex()) {
                throw new AssertionError(n.id() + " has inconsistent indexes: base=" + n.log().baseIndex()
                        + " snapshot=" + n.snapshotIndex() + " applied=" + n.lastApplied()
                        + " commit=" + n.commitIndex() + " last=" + n.log().lastIndex());
            }
            long[] before = lastIndexes.put(n.id(), new long[]{n.commitIndex(), n.lastApplied()});
            if (before != null && (n.commitIndex() < before[0] || n.lastApplied() < before[1])) {
                throw new AssertionError(n.id() + " moved backwards while running: commit " + before[0] + "->"
                        + n.commitIndex() + ", applied " + before[1] + "->" + n.lastApplied());
            }
        }
    }

    // ------------------------------------------------------------ after the storm

    /** Heal everything, bring every node back and require a working cluster. */
    private void recover() {
        event("storm over: heal, restart everything, stop dropping messages");
        cluster.network.heal();
        cluster.network.dropIf(e -> false);
        cluster.restartAll();
        RaftNode leader = cluster.awaitLeader(60 * MAX);
        CompletableFuture<Optional<String>> last = cluster.kv(leader.id()).put("final", "seed" + seed);
        cluster.runUntil(last::isDone, 60 * MAX, "the final write to complete");
        if (last.isCompletedExceptionally()) {
            // The leader changed under it; try again on whoever leads now.
            leader = cluster.awaitLeader(60 * MAX);
            last = cluster.kv(leader.id()).put("final", "seed" + seed);
            cluster.runUntil(last::isDone, 60 * MAX, "the final write to complete (second try)");
            last.join();
        }
        long target = cluster.leaders().get(0).commitIndex();
        cluster.awaitCommitEverywhere(target, 60 * MAX);
        cluster.run(3);
        step++;
        checkNodeLocalInvariants();
    }

    private void checkEverything() {
        if (!violations.isEmpty()) throw new AssertionError(violations.get(0));
        cluster.assertElectionSafety();
        cluster.assertLogMatching();
        cluster.assertCommittedEverywhere();
        cluster.assertStateMachinesAgree();
        for (var e : acknowledged.entrySet()) {
            for (NodeId id : cluster.ids()) {
                Optional<String> actual = cluster.kvs.get(id).get(e.getKey());
                if (!actual.equals(Optional.of(e.getValue()))) {
                    throw new AssertionError("acknowledged write lost: " + e.getKey() + "='" + e.getValue()
                            + "' is " + actual + " on " + id);
                }
            }
        }
        if (cluster.kvs.get(cluster.ids().get(0)).get("final").isEmpty()) {
            throw new AssertionError("the final write is missing");
        }
    }

    private ChaosReport report() {
        long entries = cluster.committed().size();
        return new ChaosReport(p.name(), seed, cluster.leadersByTerm().size(), cluster.leadersByTerm().size(),
                crashes, restarts, partitions, stalls,
                cluster.network.deliveredCount(), cluster.network.droppedCount(), cluster.network.duplicatedCount(),
                snapshotsSent, acked, notAcked, readsChecked, entries);
    }

    private void event(String what) {
        recent.addLast("step " + step + ": " + what);
        while (recent.size() > 25) recent.removeFirst();
    }

    // ------------------------------------------------------------ for tests of the harness

    TestCluster cluster() {
        return cluster;
    }
}
