package com.raftkv.rpc;

import com.raftkv.core.NodeId;
import com.raftkv.core.Snapshot;

import java.util.Objects;

/**
 * Sent by a leader to a follower that is so far behind that the entries it needs were already
 * trimmed from the leader's log (Raft paper, section 7). The whole snapshot travels in one
 * message; the paper splits it into chunks, which only matters for very large state.
 * {@code seq} works like in {@link AppendEntries}.
 */
public record InstallSnapshot(long term, NodeId leaderId, Snapshot snapshot, long seq) implements RaftMessage {

    public InstallSnapshot {
        if (term < 1) throw new IllegalArgumentException("term must be >= 1");
        Objects.requireNonNull(leaderId, "leaderId");
        Objects.requireNonNull(snapshot, "snapshot");
        if (snapshot.lastIncludedTerm() > term) {
            throw new IllegalArgumentException("snapshot term cannot be newer than the leader's term");
        }
        if (seq < 0) throw new IllegalArgumentException("seq must be >= 0");
    }
}
