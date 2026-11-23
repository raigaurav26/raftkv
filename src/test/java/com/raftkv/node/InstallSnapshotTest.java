package com.raftkv.node;

import com.raftkv.core.Command;
import com.raftkv.core.LogEntry;
import com.raftkv.core.NodeId;
import com.raftkv.core.Role;
import com.raftkv.core.Snapshot;
import com.raftkv.kv.KvStateMachine;
import com.raftkv.log.InMemoryRaftLog;
import com.raftkv.rpc.AppendEntries;
import com.raftkv.rpc.AppendResponse;
import com.raftkv.rpc.InstallSnapshot;
import com.raftkv.rpc.RaftMessage;
import com.raftkv.rpc.SnapshotResponse;
import com.raftkv.rpc.VoteResponse;
import com.raftkv.transport.MessageHandler;
import com.raftkv.transport.Transport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;

/** InstallSnapshot on a single node, with hand-written messages. */
class InstallSnapshotTest {

    private static final NodeId ME = NodeId.of("n1");
    private static final NodeId A = NodeId.of("n2");
    private static final NodeId B = NodeId.of("n3");

    private record Sent(NodeId to, RaftMessage message) { }

    private final List<Sent> sent = new ArrayList<>();
    private final List<String> events = new ArrayList<>();
    private InMemoryRaftLog log;
    private KvStateMachine kv;
    private InMemorySnapshotStore snapshots;
    private RaftNode node;

    @BeforeEach
    void setUp() {
        log = new InMemoryRaftLog();
        kv = new KvStateMachine();
        snapshots = new InMemorySnapshotStore();
        node = newNode(RaftConfig.DEFAULT);
    }

    private RaftNode newNode(RaftConfig config) {
        Transport capture = new Transport() {
            @Override public void register(NodeId n, MessageHandler h) { }
            @Override public void unregister(NodeId n) { }
            @Override public void send(NodeId from, NodeId to, RaftMessage m) { sent.add(new Sent(to, m)); }
        };
        SnapshotStore watching = new SnapshotStore() {
            @Override public Optional<Snapshot> load() { return snapshots.load(); }
            @Override public void save(Snapshot s) {
                events.add("saved " + s.lastIncludedIndex() + " while log base was " + log.baseIndex());
                snapshots.save(s);
            }
        };
        return new RaftNode(ME, Set.of(A, B), capture, log, new InMemoryStateStore(), kv, watching,
                config, new Random(0), NodeListener.NONE);
    }

    private static Snapshot snapshotOf(long index, long term, String... keysAndValues) {
        KvStateMachine donor = new KvStateMachine();
        long i = 1;
        for (int k = 0; k < keysAndValues.length; k += 2) {
            donor.apply(new LogEntry(term, i++, Command.put(keysAndValues[k], keysAndValues[k + 1])));
        }
        while (i <= index) donor.apply(new LogEntry(term, i++, Command.noop()));
        return new Snapshot(index, term, donor.snapshot());
    }

    private SnapshotResponse lastResponse() {
        return (SnapshotResponse) sent.get(sent.size() - 1).message();
    }

    // ------------------------------------------------------------ follower side

    @Test
    void installsASnapshotThatIsAheadOfTheLog() {
        log.append(1, Command.put("old", "x"));
        node.onMessage(A, new InstallSnapshot(3, A, snapshotOf(10, 3, "a", "1", "b", "2"), 7));

        assertEquals(10, node.lastApplied());
        assertEquals(10, node.commitIndex());
        assertEquals(10, node.snapshotIndex());
        assertEquals(10, log.baseIndex());
        assertEquals(10, log.lastIndex());
        assertEquals(3, log.baseTerm());
        assertEquals(Optional.of("2"), kv.get("b"));
        assertEquals(Optional.empty(), kv.get("old"), "the old state is replaced, not merged");
        assertEquals(A, node.leaderId().orElseThrow());
        assertEquals(3, node.term());
        SnapshotResponse r = lastResponse();
        assertEquals(10, r.matchIndex());
        assertEquals(7, r.seq(), "the reply echoes the request number");
        assertEquals(3, r.term());
        assertEquals(snapshots.load().orElseThrow().lastIncludedIndex(), 10);
    }

    @Test
    void keepsLogEntriesAfterTheSnapshotWhenTheLogAgreesWithIt() {
        for (int i = 1; i <= 6; i++) log.append(2, Command.put("k" + i, "v" + i));
        node.onMessage(A, new AppendEntries(2, A, 0, 0, log.entriesFrom(1, 6), 0)); // learns the leader, commits nothing
        node.onMessage(A, new InstallSnapshot(2, A, snapshotOf(4, 2, "k1", "v1"), 1));
        assertEquals(4, log.baseIndex());
        assertEquals(6, log.lastIndex(), "entries 5 and 6 agree with the snapshot's history and stay");
        assertEquals(4, node.commitIndex());
    }

    @Test
    void dropsTheWholeLogWhenItDisagreesWithTheSnapshot() {
        for (int i = 1; i <= 6; i++) log.append(1, Command.put("k" + i, "v" + i));
        node.onMessage(A, new InstallSnapshot(3, A, snapshotOf(4, 3), 1)); // snapshot says entry 4 had term 3
        assertEquals(4, log.baseIndex());
        assertEquals(4, log.lastIndex());
        assertEquals(3, log.lastTerm());
    }

    @Test
    void savesTheSnapshotBeforeTouchingTheLog() {
        for (int i = 1; i <= 6; i++) log.append(1, Command.put("k" + i, "v" + i));
        node.onMessage(A, new InstallSnapshot(2, A, snapshotOf(5, 2), 1));
        assertEquals(List.of("saved 5 while log base was 0"), events);
    }

    @Test
    void ignoresASnapshotItAlreadyCovers() {
        node.onMessage(A, new InstallSnapshot(2, A, snapshotOf(10, 2, "a", "1"), 1));
        events.clear();
        kv.apply(new LogEntry(2, 11, Command.put("later", "x"))); // pretend we moved on
        node.onMessage(A, new AppendEntries(2, A, 10, 2, List.of(new LogEntry(2, 11, Command.put("later", "x"))), 11));
        assertEquals(11, node.commitIndex());

        node.onMessage(A, new InstallSnapshot(2, A, snapshotOf(8, 2, "a", "OLD"), 2)); // delayed, older snapshot
        assertTrue(events.isEmpty(), "nothing is saved");
        assertEquals(Optional.of("1"), kv.get("a"), "state is not rolled back");
        assertEquals(11, node.commitIndex());
        assertEquals(8, lastResponse().matchIndex(), "still acknowledged, so the leader moves on");
    }

    @Test
    void rejectsASnapshotFromAStaleTerm() {
        node.onMessage(A, new AppendEntries(5, A, 0, 0, List.of(), 0));
        node.onMessage(B, new InstallSnapshot(4, B, snapshotOf(10, 4, "x", "y"), 3));
        SnapshotResponse r = lastResponse();
        assertFalse(r.accepted());
        assertEquals(5, r.term());
        assertEquals(0, node.lastApplied());
        assertEquals(A, node.leaderId().orElseThrow());
    }

    @Test
    void aNewerTermSnapshotMakesACandidateAFollower() {
        while (node.role() != Role.CANDIDATE) node.tick();
        long term = node.term();
        node.onMessage(A, new InstallSnapshot(term + 1, A, snapshotOf(3, term + 1), 1));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(term + 1, node.term());
        assertEquals(3, node.lastApplied());
    }

    @Test
    void sameTermSnapshotAlsoMakesACandidateGiveUp() {
        while (node.role() != Role.CANDIDATE) node.tick();
        long term = node.term();
        node.onMessage(A, new InstallSnapshot(term, A, snapshotOf(2, term), 1));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(A, node.leaderId().orElseThrow());
    }

    @Test
    void restartAfterInstallingResumesFromTheSnapshot() {
        node.onMessage(A, new InstallSnapshot(2, A, snapshotOf(10, 2, "a", "1"), 1));
        KvStateMachine kv2 = new KvStateMachine();
        Transport sink = new Transport() {
            @Override public void register(NodeId n, MessageHandler h) { }
            @Override public void unregister(NodeId n) { }
            @Override public void send(NodeId from, NodeId to, RaftMessage m) { }
        };
        RaftNode restarted = new RaftNode(ME, Set.of(A, B), sink, new InMemoryRaftLog(), new InMemoryStateStore(),
                kv2, snapshots, RaftConfig.DEFAULT, new Random(0), NodeListener.NONE);
        assertEquals(10, restarted.lastApplied());
        assertEquals(Optional.of("1"), kv2.get("a"));
    }

    @Test
    void writesThisNodeProposedAsLeaderAreFailedNotLeftHanging() {
        while (node.role() != Role.CANDIDATE) node.tick();
        node.onMessage(A, VoteResponse.grant(node.term()));
        assertEquals(Role.LEADER, node.role());
        CompletableFuture<Object> pending = node.submit(Command.put("p", "1")); // index 2, never committed
        long term = node.term();

        node.onMessage(B, new InstallSnapshot(term + 1, B, snapshotOf(5, term + 1), 1));
        assertTrue(pending.isCompletedExceptionally());
        CompletionException e = assertThrows(CompletionException.class, pending::join);
        assertInstanceOf(LeadershipLostException.class, e.getCause());
    }

    // ------------------------------------------------------------ leader side

    private RaftNode leaderWithSnapshotAt(long snapshotIndex, RaftConfig config) {
        // A single node log: entries 1..snapshotIndex+2 in term 1 so a snapshot can be taken.
        RaftNode leader = newNode(config);
        while (leader.role() != Role.CANDIDATE) leader.tick();
        leader.onMessage(A, VoteResponse.grant(leader.term()));
        assertEquals(Role.LEADER, leader.role());
        for (long i = log.lastIndex(); i < snapshotIndex + 1; i++) leader.propose(Command.put("k" + i, "v"));
        leader.onMessage(A, AppendResponse.success(leader.term(), log.lastIndex()));
        leader.onMessage(B, AppendResponse.success(leader.term(), log.lastIndex()));
        assertEquals(log.lastIndex(), leader.commitIndex());
        assertTrue(leader.takeSnapshot());
        return leader;
    }

    private List<RaftMessage> sentTo(NodeId peer) {
        return sent.stream().filter(s -> s.to().equals(peer)).map(Sent::message).toList();
    }

    @Test
    void newLeaderProbesBackThenSendsASnapshotOnce() {
        // Leader with a trimmed log wins a new term; follower B has nothing.
        RaftNode first = leaderWithSnapshotAt(8, RaftConfig.DEFAULT);
        long term = first.term();
        // Step down and win again, so nextIndex for every peer restarts at lastIndex + 1 and matchIndex at 0.
        first.onMessage(A, AppendEntries.heartbeat(term + 1, A, 0, 0, 0));
        while (first.role() != Role.CANDIDATE) first.tick();
        first.onMessage(A, VoteResponse.grant(first.term()));
        assertEquals(Role.LEADER, first.role());
        sent.clear();

        first.onMessage(B, AppendResponse.conflict(first.term(), 1).withSeq(1));
        List<RaftMessage> toB = sentTo(B);
        long installs = toB.stream().filter(m -> m instanceof InstallSnapshot).count();
        assertEquals(1, installs, "probing below the base triggers one snapshot");
        InstallSnapshot is = (InstallSnapshot) toB.stream().filter(m -> m instanceof InstallSnapshot).findFirst().orElseThrow();
        assertEquals(first.snapshotIndex(), is.snapshot().lastIncludedIndex());

        // Heartbeats during the next election timeout are plain AppendEntries, not another snapshot.
        sent.clear();
        for (int i = 0; i < RaftConfig.DEFAULT.electionTimeoutMin() - 2; i++) first.tick();
        assertTrue(sentTo(B).stream().noneMatch(m -> m instanceof InstallSnapshot));
        assertTrue(sentTo(B).stream().anyMatch(m -> m instanceof AppendEntries ae && ae.isHeartbeat()),
                "B still hears from its leader, so it does not start an election");

        // No reply for a whole election timeout: send it again.
        sent.clear();
        for (int i = 0; i < RaftConfig.DEFAULT.electionTimeoutMin() + 2; i++) first.tick();
        assertTrue(sentTo(B).stream().anyMatch(m -> m instanceof InstallSnapshot));

        // The reply moves B forward; the leader continues with ordinary entries after the snapshot.
        sent.clear();
        first.onMessage(B, new SnapshotResponse(first.term(), first.snapshotIndex(), 99));
        assertEquals(first.snapshotIndex(), first.matchIndexOf(B).orElseThrow());
        assertTrue(sentTo(B).stream().noneMatch(m -> m instanceof InstallSnapshot));
        sent.clear();
        first.tick();
        for (int i = 0; i < RaftConfig.DEFAULT.heartbeatInterval(); i++) first.tick();
        AppendEntries next = (AppendEntries) sentTo(B).stream().filter(m -> m instanceof AppendEntries).findFirst().orElseThrow();
        assertEquals(first.snapshotIndex(), next.prevLogIndex());
    }

    @Test
    void snapshotReplyCountsAsAnAcknowledgementOfLeadershipForReads() {
        RaftNode leader = leaderWithSnapshotAt(4, RaftConfig.DEFAULT);
        CompletableFuture<Long> read = leader.readBarrier();
        assertFalse(read.isDone());
        long seq = sent.stream().map(Sent::message).filter(AppendEntries.class::isInstance)
                .mapToLong(m -> ((AppendEntries) m).seq()).max().orElseThrow();
        leader.onMessage(B, new SnapshotResponse(leader.term(), 1, seq));
        assertTrue(read.isDone(), "a reply proves B still follows this leader");
    }
}
