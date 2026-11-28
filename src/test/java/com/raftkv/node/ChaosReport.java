package com.raftkv.node;

/** What happened in one chaos run. Two runs with the same profile and seed give equal reports. */
record ChaosReport(
        String profile, long seed,
        long elections, long leaderTerms,
        long crashes, long restarts, long partitions, long stalls,
        long messagesDelivered, long messagesDropped, long messagesDuplicated, long snapshotsSent,
        long writesAcknowledged, long writesFailedOrUnknown, long readsChecked,
        long entriesCommitted) {

    @Override
    public String toString() {
        return profile + " seed=" + seed + ": " + entriesCommitted + " entries committed, "
                + writesAcknowledged + " writes acknowledged (" + writesFailedOrUnknown + " failed or unknown), "
                + readsChecked + " reads checked; " + leaderTerms + " terms with a leader; "
                + crashes + " crashes, " + restarts + " restarts, " + partitions + " re-splits, " + stalls + " clock stalls; "
                + messagesDelivered + " messages delivered, " + messagesDropped + " dropped, "
                + messagesDuplicated + " duplicated, " + snapshotsSent + " snapshots sent";
    }
}
