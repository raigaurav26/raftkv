package com.raftkv.node;

import com.raftkv.core.NodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs every {@link ChaosProfile} against many seeds and checks Raft's safety properties the
 * whole time. Knobs (system properties): {@code chaos.seeds} (default 8 per profile),
 * {@code chaos.seed} to replay one seed, {@code chaos.profile} to pick one profile.
 */
class ChaosTest {

    @TempDir
    Path tmp;

    @Test
    void everyProfileSurvivesManySeeds() throws Exception {
        int seeds = Integer.getInteger("chaos.seeds", 8);
        String only = System.getProperty("chaos.profile");
        String replay = System.getProperty("chaos.seed");
        List<ChaosReport> reports = new ArrayList<>();
        for (ChaosProfile p : ChaosProfile.all()) {
            if (only != null && !only.equals(p.name())) continue;
            for (int i = 0; i < seeds; i++) {
                long seed = replay != null ? Long.parseLong(replay) : 1000L + i;
                Path dir = Files.createTempDirectory(tmp, p.name());
                reports.add(new ChaosRunner(p, seed, dir).run());
                if (replay != null) break;
            }
        }
        reports.stream().filter(r -> r.seed() % 4 == 0 || reports.size() < 6)
                .forEach(r -> System.out.println("[chaos] " + r));
        assertTrue(reports.stream().mapToLong(ChaosReport::entriesCommitted).sum() > 0);
    }

    @Test
    void harnessActuallyInjectsFaults() throws Exception {
        long crashes = 0, partitions = 0, dropped = 0, duplicated = 0, snapshots = 0;
        for (long seed = 1; seed <= 4; seed++) {
            for (ChaosProfile p : ChaosProfile.all()) {
                ChaosReport r = new ChaosRunner(p, seed, Files.createTempDirectory(tmp, "inj")).run();
                crashes += r.crashes();
                partitions += r.partitions();
                dropped += r.messagesDropped();
                duplicated += r.messagesDuplicated();
                snapshots += r.snapshotsSent();
            }
        }
        assertTrue(crashes > 0 && partitions > 0 && dropped > 0 && duplicated > 0 && snapshots > 0,
                "faults: crashes=" + crashes + " partitions=" + partitions + " dropped=" + dropped
                        + " duplicated=" + duplicated + " snapshots=" + snapshots);
    }

    @Test
    void sameSeedGivesSameRun() throws Exception {
        ChaosProfile p = ChaosProfile.crashes();
        ChaosReport a = new ChaosRunner(p, 77, Files.createTempDirectory(tmp, "a")).run();
        ChaosReport b = new ChaosRunner(p, 77, Files.createTempDirectory(tmp, "b")).run();
        assertEquals(a, b);
    }

    @Test
    void detectsTwoLeadersInOneTerm() {
        TestCluster c = new TestCluster(3, 1);
        c.noteLeader(NodeId.of("n1"), 4);
        c.assertElectionSafety();
        c.noteLeader(NodeId.of("n2"), 4);
        assertThrows(AssertionError.class, c::assertElectionSafety);
    }
}
