package com.raftkv.rpc;

/**
 * Reply to {@link InstallSnapshot}. {@code term} is the follower's current term.
 * {@code matchIndex} is the last index the follower now has in common with the leader (the
 * snapshot's last index, or more if it already had it); 0 means the follower rejected the
 * message because the leader's term was stale. {@code seq} echoes the request.
 */
public record SnapshotResponse(long term, long matchIndex, long seq) implements RaftMessage {

    public SnapshotResponse {
        if (term < 0 || matchIndex < 0 || seq < 0) throw new IllegalArgumentException("values must be >= 0");
    }

    public boolean accepted() {
        return matchIndex > 0;
    }
}
