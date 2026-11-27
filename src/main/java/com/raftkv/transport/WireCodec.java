package com.raftkv.transport;

import com.raftkv.core.LogEntry;
import com.raftkv.core.NodeId;
import com.raftkv.core.Snapshot;
import com.raftkv.rpc.AppendEntries;
import com.raftkv.rpc.AppendResponse;
import com.raftkv.rpc.InstallSnapshot;
import com.raftkv.rpc.RaftMessage;
import com.raftkv.rpc.RequestVote;
import com.raftkv.rpc.SnapshotResponse;
import com.raftkv.rpc.VoteResponse;
import com.raftkv.storage.CorruptStorageException;
import com.raftkv.storage.EntryCodec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Binary form of {@link RaftMessage}s on the wire: a magic byte, a type byte, then the fields
 * in declaration order. Decoding treats its input as hostile: every length is checked against
 * what is left, trailing bytes are rejected, and the message records' own validation runs, so
 * anything malformed ends as a {@link WireFormatException} and never as another exception.
 * There is no authentication; the cluster network must be trusted.
 */
public final class WireCodec {

    private static final int MAGIC = 0x52;
    private static final int REQUEST_VOTE = 1;
    private static final int VOTE_RESPONSE = 2;
    private static final int APPEND_ENTRIES = 3;
    private static final int APPEND_RESPONSE = 4;
    private static final int INSTALL_SNAPSHOT = 5;
    private static final int SNAPSHOT_RESPONSE = 6;

    private WireCodec() {
    }

    public static byte[] encode(RaftMessage message) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(MAGIC);
            switch (message) {
                case RequestVote m -> {
                    out.writeByte(REQUEST_VOTE);
                    out.writeLong(m.term());
                    writeString(out, m.candidateId().value());
                    out.writeLong(m.lastLogIndex());
                    out.writeLong(m.lastLogTerm());
                }
                case VoteResponse m -> {
                    out.writeByte(VOTE_RESPONSE);
                    out.writeLong(m.term());
                    out.writeBoolean(m.granted());
                }
                case AppendEntries m -> {
                    out.writeByte(APPEND_ENTRIES);
                    out.writeLong(m.term());
                    writeString(out, m.leaderId().value());
                    out.writeLong(m.prevLogIndex());
                    out.writeLong(m.prevLogTerm());
                    out.writeLong(m.leaderCommit());
                    out.writeLong(m.seq());
                    out.writeInt(m.entries().size());
                    for (LogEntry e : m.entries()) {
                        byte[] b = EntryCodec.encode(e);
                        out.writeInt(b.length);
                        out.write(b);
                    }
                }
                case AppendResponse m -> {
                    out.writeByte(APPEND_RESPONSE);
                    out.writeLong(m.term());
                    out.writeBoolean(m.success());
                    out.writeLong(m.matchIndex());
                    out.writeLong(m.conflictIndex());
                    out.writeLong(m.seq());
                }
                case InstallSnapshot m -> {
                    out.writeByte(INSTALL_SNAPSHOT);
                    out.writeLong(m.term());
                    writeString(out, m.leaderId().value());
                    out.writeLong(m.snapshot().lastIncludedIndex());
                    out.writeLong(m.snapshot().lastIncludedTerm());
                    byte[] data = m.snapshot().data();
                    out.writeInt(data.length);
                    out.write(data);
                    out.writeLong(m.seq());
                }
                case SnapshotResponse m -> {
                    out.writeByte(SNAPSHOT_RESPONSE);
                    out.writeLong(m.term());
                    out.writeLong(m.matchIndex());
                    out.writeLong(m.seq());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e); // cannot happen on a byte array
        }
        return bytes.toByteArray();
    }

    public static RaftMessage decode(byte[] payload) throws WireFormatException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            if (in.readUnsignedByte() != MAGIC) throw new WireFormatException("not a raftkv message");
            int type = in.readUnsignedByte();
            RaftMessage message = switch (type) {
                case REQUEST_VOTE -> new RequestVote(in.readLong(), readNodeId(in), in.readLong(), in.readLong());
                case VOTE_RESPONSE -> new VoteResponse(in.readLong(), in.readBoolean());
                case APPEND_ENTRIES -> readAppendEntries(in);
                case APPEND_RESPONSE ->
                        new AppendResponse(in.readLong(), in.readBoolean(), in.readLong(), in.readLong(), in.readLong());
                case INSTALL_SNAPSHOT -> readInstallSnapshot(in);
                case SNAPSHOT_RESPONSE -> new SnapshotResponse(in.readLong(), in.readLong(), in.readLong());
                default -> throw new WireFormatException("unknown message type " + type);
            };
            if (in.available() != 0) throw new WireFormatException("trailing bytes after message");
            return message;
        } catch (IOException e) {
            throw new WireFormatException("truncated message", e);
        } catch (IllegalArgumentException | NullPointerException | CorruptStorageException e) {
            throw new WireFormatException("invalid message: " + e.getMessage(), e);
        }
    }

    private static AppendEntries readAppendEntries(DataInputStream in) throws IOException, WireFormatException {
        long term = in.readLong();
        NodeId leader = readNodeId(in);
        long prevIndex = in.readLong();
        long prevTerm = in.readLong();
        long commit = in.readLong();
        long seq = in.readLong();
        int count = in.readInt();
        if (count < 0 || (long) count * 4 > in.available()) throw new WireFormatException("bad entry count " + count);
        List<LogEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int len = in.readInt();
            if (len < 0 || len > in.available()) throw new WireFormatException("bad entry length " + len);
            entries.add(EntryCodec.decode(in.readNBytes(len)));
        }
        return new AppendEntries(term, leader, prevIndex, prevTerm, entries, commit, seq);
    }

    private static InstallSnapshot readInstallSnapshot(DataInputStream in) throws IOException, WireFormatException {
        long term = in.readLong();
        NodeId leader = readNodeId(in);
        long index = in.readLong();
        long lastTerm = in.readLong();
        int len = in.readInt();
        if (len < 0 || len > in.available()) throw new WireFormatException("bad snapshot length " + len);
        byte[] data = in.readNBytes(len);
        long seq = in.readLong();
        return new InstallSnapshot(term, leader, new Snapshot(index, lastTerm, data), seq);
    }

    private static NodeId readNodeId(DataInputStream in) throws IOException, WireFormatException {
        return NodeId.of(readString(in));
    }

    private static void writeString(DataOutputStream out, String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(DataInputStream in) throws IOException, WireFormatException {
        int len = in.readInt();
        if (len < 0 || len > 64 || len > in.available()) throw new WireFormatException("bad string length " + len);
        return new String(in.readNBytes(len), StandardCharsets.UTF_8);
    }
}
