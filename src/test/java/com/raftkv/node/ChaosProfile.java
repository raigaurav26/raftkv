package com.raftkv.node;

/**
 * How hostile a chaos run is. Probabilities are per message or per step. Everything is driven
 * by one seeded random source, so a run is fully determined by (profile, seed).
 *
 * @param nodes               cluster size
 * @param steps               length of the chaos phase, in ticks
 * @param drop                chance each delivered message is lost
 * @param duplicate           chance each delivered message is delivered twice
 * @param maxDeliveriesPerStep messages delivered per tick, picked at random from everything in
 *                            flight (so messages are delayed and reordered); small values make
 *                            the network slow
 * @param crash               chance per step that a random running node is killed
 * @param tornWrite           chance that a crash also leaves half a record at the end of the log
 * @param restart             chance per step that a random dead node is restarted
 * @param maxDown             most nodes down at once
 * @param partition           chance per step that the network is re-split (or healed)
 * @param clockStall          chance per node per step that its clock does not tick (a slow node)
 * @param writes              chance per step that each leader is given a client write
 * @param reads               chance per step that each leader is given a client read
 * @param snapshotThreshold   applied entries between snapshots, 0 = off
 */
record ChaosProfile(
        String name, int nodes, int steps,
        double drop, double duplicate, int maxDeliveriesPerStep,
        double crash, double tornWrite, double restart, int maxDown,
        double partition, double clockStall,
        double writes, double reads, int snapshotThreshold) {

    private static final int ALL = 1_000;

    /** No faults at all: the baseline. Also checks that the cluster makes steady progress. */
    static ChaosProfile calm() {
        return new ChaosProfile("calm", 3, 600, 0, 0, ALL, 0, 0, 0, 0, 0, 0, 0.5, 0.2, 0);
    }

    /** A bad network: loss, duplicates, delay and reordering. Nobody crashes. */
    static ChaosProfile lossyNetwork() {
        return new ChaosProfile("lossy-network", 5, 1200, 0.15, 0.10, 8, 0, 0, 0, 0, 0, 0, 0.5, 0.2, 0);
    }

    /** The network keeps splitting into groups and healing. */
    static ChaosProfile partitions() {
        return new ChaosProfile("partitions", 5, 1500, 0.05, 0.03, 12, 0, 0, 0, 0, 0.02, 0, 0.5, 0.2, 0);
    }

    /** Nodes keep dying (sometimes mid-write) and coming back from disk. */
    static ChaosProfile crashes() {
        return new ChaosProfile("crashes", 5, 1500, 0.05, 0.03, 12, 0.03, 0.5, 0.05, 2, 0, 0, 0.5, 0.2, 0);
    }

    /** Crashes, splits, loss and slow nodes with snapshots every 6 entries: InstallSnapshot gets exercised. */
    static ChaosProfile snapshots() {
        return new ChaosProfile("snapshots", 5, 1500, 0.05, 0.05, 12, 0.02, 0.5, 0.05, 2, 0.02, 0.05, 0.6, 0.2, 6);
    }

    /** Everything at once on three nodes, where one failure already costs the majority's slack. */
    static ChaosProfile nastyThreeNodes() {
        return new ChaosProfile("nasty-3-nodes", 3, 1500, 0.10, 0.08, 6, 0.02, 0.5, 0.06, 1, 0.02, 0.05, 0.5, 0.2, 10);
    }

    static java.util.List<ChaosProfile> all() {
        return java.util.List.of(calm(), lossyNetwork(), partitions(), crashes(), snapshots(), nastyThreeNodes());
    }
}
