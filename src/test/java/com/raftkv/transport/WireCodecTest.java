package com.raftkv.transport;

import com.raftkv.core.Command;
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
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class WireCodecTest {

    private static final NodeId N1 = NodeId.of("n1");

    private static List<RaftMessage> samples() {
        return List.of(
                new RequestVote(7, N1, 12, 6),
                new RequestVote(1, N1, 0, 0),
                VoteResponse.grant(7),
                VoteResponse.reject(8),
                AppendEntries.heartbeat(5, N1, 9, 4, 8),
                new AppendEntries(5, N1, 2, 1, List.of(
                        new LogEntry(5, 3, Command.put("ключ", "値 ✓")),
                        new LogEntry(5, 4, Command.delete("k")),
                        new LogEntry(5, 5, Command.noop())), 2, 77),
                AppendResponse.success(5, 9).withSeq(3),
                AppendResponse.conflict(5, 4).withSeq(3),
                AppendResponse.staleTerm(6),
                new InstallSnapshot(9, N1, new Snapshot(100, 8, new byte[]{1, 2, 3, 0, -1}), 42),
                new InstallSnapshot(9, N1, new Snapshot(100, 8, new byte[0]), 0),
                new SnapshotResponse(9, 100, 42),
                new SnapshotResponse(9, 0, 1));
    }

    @Test
    void everyMessageRoundTrips() throws WireFormatException {
        for (RaftMessage m : samples()) {
            assertEquals(m, WireCodec.decode(WireCodec.encode(m)), m.getClass().getSimpleName());
        }
    }

    @Test
    void everyTruncationIsRejectedCleanly() {
        for (RaftMessage m : samples()) {
            byte[] bytes = WireCodec.encode(m);
            for (int len = 0; len < bytes.length; len++) {
                byte[] cut = java.util.Arrays.copyOf(bytes, len);
                assertThrows(WireFormatException.class, () -> WireCodec.decode(cut),
                        m.getClass().getSimpleName() + " cut to " + len);
            }
        }
    }

    @Test
    void trailingBytesAreRejected() {
        for (RaftMessage m : samples()) {
            byte[] bytes = java.util.Arrays.copyOf(WireCodec.encode(m), WireCodec.encode(m).length + 1);
            assertThrows(WireFormatException.class, () -> WireCodec.decode(bytes));
        }
    }

    /** Whatever the bytes are, decoding either gives a valid message or a WireFormatException, nothing else. */
    @Test
    void randomlyCorruptedMessagesNeverEscapeAsOtherExceptions() {
        Random rnd = new Random(1);
        int rejected = 0;
        for (int round = 0; round < 20_000; round++) {
            byte[] bytes = WireCodec.encode(samples().get(rnd.nextInt(samples().size())));
            int flips = 1 + rnd.nextInt(4);
            for (int i = 0; i < flips; i++) bytes[rnd.nextInt(bytes.length)] = (byte) rnd.nextInt(256);
            try {
                RaftMessage m = WireCodec.decode(bytes);
                assertNotNull(m);
                assertEquals(m, WireCodec.decode(WireCodec.encode(m)), "a message that decodes re-encodes to itself");
            } catch (WireFormatException expected) {
                rejected++;
            }
        }
        assertTrue(rejected > 1000, "corruption is usually detected");
    }

    @Test
    void pureGarbageIsRejected() {
        Random rnd = new Random(2);
        for (int i = 0; i < 5000; i++) {
            byte[] junk = new byte[rnd.nextInt(80)];
            rnd.nextBytes(junk);
            try {
                WireCodec.decode(junk);
            } catch (WireFormatException expected) {
                // fine
            }
        }
        assertThrows(WireFormatException.class, () -> WireCodec.decode(new byte[0]));
        assertThrows(WireFormatException.class, () -> WireCodec.decode(new byte[]{0x52, 99}));
        assertThrows(WireFormatException.class, () -> WireCodec.decode(new byte[]{0x00, 1}));
    }

    @Test
    void hugeLengthsAreRejectedWithoutAllocating() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(0x52);
            out.writeByte(3); // AppendEntries
            out.writeLong(5);
            out.writeInt(2);
            out.writeBytes("n1");
            out.writeLong(0);
            out.writeLong(0);
            out.writeLong(0);
            out.writeLong(0);
            out.writeInt(Integer.MAX_VALUE); // claims two billion entries
        }
        assertThrows(WireFormatException.class, () -> WireCodec.decode(bytes.toByteArray()));

        ByteArrayOutputStream snap = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(snap)) {
            out.writeByte(0x52);
            out.writeByte(5); // InstallSnapshot
            out.writeLong(5);
            out.writeInt(2);
            out.writeBytes("n1");
            out.writeLong(3);
            out.writeLong(2);
            out.writeInt(Integer.MAX_VALUE); // claims a 2 GB snapshot
        }
        assertThrows(WireFormatException.class, () -> WireCodec.decode(snap.toByteArray()));
    }

    @Test
    void messagesThatBreakTheirOwnRulesAreRejected() throws IOException {
        // A RequestVote whose lastLogTerm is newer than its term is invalid.
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(0x52);
            out.writeByte(1);
            out.writeLong(2);
            out.writeInt(2);
            out.writeBytes("n1");
            out.writeLong(5);
            out.writeLong(9);
        }
        assertThrows(WireFormatException.class, () -> WireCodec.decode(bytes.toByteArray()));
    }

    @Test
    void badNodeNamesAreRejected() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(0x52);
            out.writeByte(1);
            out.writeLong(2);
            out.writeInt(3);
            out.writeBytes("a b");
            out.writeLong(0);
            out.writeLong(0);
        }
        assertThrows(WireFormatException.class, () -> WireCodec.decode(bytes.toByteArray()));
    }
}
