package com.raftkv.server;

import com.raftkv.core.NodeId;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class MainOptionsTest {

    private static final String PEERS = "n1=http://127.0.0.1:8081,n2=http://127.0.0.1:8082,n3=http://localhost:8083";

    private static String[] args(String... a) {
        return a;
    }

    @Test
    void parsesAFullCommandLine() {
        Main.Options o = Main.Options.parse(args("--id", "n2", "--data", "/tmp/n2", "--peers", PEERS,
                "--bind", "127.0.0.1", "--snapshot-threshold", "50"));
        assertEquals(NodeId.of("n2"), o.id());
        assertEquals(Path.of("/tmp/n2"), o.dataDir());
        assertEquals("127.0.0.1", o.bind());
        assertEquals(50, o.snapshotThreshold());
        assertEquals(3, o.peers().size());
        assertEquals(URI.create("http://127.0.0.1:8082"), o.peers().get(NodeId.of("n2")));
        assertEquals(URI.create("http://localhost:8083"), o.peers().get(NodeId.of("n3")));
    }

    @Test
    void defaultsAreSensible() {
        Main.Options o = Main.Options.parse(args("--id", "n1", "--data", "d", "--peers", PEERS));
        assertEquals("0.0.0.0", o.bind());
        assertEquals(1000, o.snapshotThreshold());
    }

    @Test
    void trailingSlashOnAnAddressIsFine() {
        Map<NodeId, URI> peers = Main.parsePeers("n1=http://h:1/,n2=http://h:2");
        assertEquals(URI.create("http://h:1"), peers.get(NodeId.of("n1")));
    }

    @Test
    void rejectsBadInput() {
        String[][] bad = {
                {"--data", "d", "--peers", PEERS},                                   // no id
                {"--id", "n1", "--peers", PEERS},                                    // no data
                {"--id", "n1", "--data", "d"},                                       // no peers
                {"--id", "n9", "--data", "d", "--peers", PEERS},                     // not in peers
                {"--id", "n1", "--data", "d", "--peers", "n1=https://h:1"},          // https
                {"--id", "n1", "--data", "d", "--peers", "n1=http://h"},             // no port
                {"--id", "n1", "--data", "d", "--peers", "n1=http://h:1/path"},      // path
                {"--id", "n1", "--data", "d", "--peers", "n1=http://h:1,n1=http://h:2"}, // twice
                {"--id", "n1", "--data", "d", "--peers", "http://h:1"},              // no id=
                {"--id", "n 1", "--data", "d", "--peers", "n1=http://h:1"},          // bad id
                {"--id", "n1", "--data", "d", "--peers", PEERS, "--snapshot-threshold", "x"},
                {"--id", "n1", "--data", "d", "--peers", PEERS, "--snapshot-threshold", "-1"},
                {"--id", "n1", "--data", "d", "--peers", PEERS, "--color", "red"},
                {"--id", "n1", "--data", "d", "--peers", PEERS, "--id", "n2"},
                {"--id", "n1", "--data"},
                {"id", "n1"},
        };
        for (String[] a : bad) {
            assertThrows(IllegalArgumentException.class, () -> Main.Options.parse(a), String.join(" ", a));
        }
    }
}
