package com.raftkv.server;

import com.raftkv.core.NodeId;
import com.raftkv.node.RaftConfig;

import java.net.URI;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Starts one node.
 *
 * <pre>
 *   java -cp target/classes com.raftkv.server.Main \
 *       --id n1 --data ./data/n1 \
 *       --peers n1=http://127.0.0.1:8081,n2=http://127.0.0.1:8082,n3=http://127.0.0.1:8083
 * </pre>
 *
 * The node listens on the port of its own entry in {@code --peers}. Optional: {@code --bind}
 * (listen address, default 0.0.0.0) and {@code --snapshot-threshold} (applied entries between
 * snapshots, default 1000, 0 turns snapshots off).
 */
public final class Main {

    record Options(NodeId id, Map<NodeId, URI> peers, Path dataDir, String bind, int snapshotThreshold) {

        static final String USAGE = """
                usage: Main --id <node> --peers <id=url,id=url,...> --data <dir> [--bind <address>] [--snapshot-threshold <n>]
                example: Main --id n1 --data ./data/n1 --peers n1=http://127.0.0.1:8081,n2=http://127.0.0.1:8082,n3=http://127.0.0.1:8083""";

        static Options parse(String[] args) {
            Map<String, String> values = new LinkedHashMap<>();
            for (int i = 0; i < args.length; i += 2) {
                String flag = args[i];
                if (!flag.startsWith("--")) throw new IllegalArgumentException("unexpected argument '" + flag + "'");
                if (i + 1 >= args.length) throw new IllegalArgumentException(flag + " needs a value");
                if (values.put(flag.substring(2), args[i + 1]) != null) {
                    throw new IllegalArgumentException(flag + " given twice");
                }
            }
            for (String key : values.keySet()) {
                if (!java.util.Set.of("id", "peers", "data", "bind", "snapshot-threshold").contains(key)) {
                    throw new IllegalArgumentException("unknown option --" + key);
                }
            }
            NodeId id = NodeId.of(require(values, "id"));
            Map<NodeId, URI> peers = parsePeers(require(values, "peers"));
            if (!peers.containsKey(id)) throw new IllegalArgumentException("--peers must include " + id + " itself");
            int threshold = 1000;
            if (values.containsKey("snapshot-threshold")) {
                try {
                    threshold = Integer.parseInt(values.get("snapshot-threshold"));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("--snapshot-threshold must be a number");
                }
                if (threshold < 0) throw new IllegalArgumentException("--snapshot-threshold must be >= 0");
            }
            return new Options(id, peers, Path.of(require(values, "data")), values.getOrDefault("bind", "0.0.0.0"), threshold);
        }

        private static String require(Map<String, String> values, String key) {
            String v = values.get(key);
            if (v == null) throw new IllegalArgumentException("missing --" + key);
            return v;
        }
    }

    static Map<NodeId, URI> parsePeers(String text) {
        Map<NodeId, URI> peers = new LinkedHashMap<>();
        for (String part : text.split(",")) {
            int eq = part.indexOf('=');
            if (eq < 1) throw new IllegalArgumentException("peer '" + part + "' must look like n1=http://host:port");
            NodeId id = NodeId.of(part.substring(0, eq));
            URI uri;
            try {
                uri = URI.create(part.substring(eq + 1));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("bad address for " + id + ": " + e.getMessage());
            }
            if (!"http".equals(uri.getScheme()) || uri.getHost() == null || uri.getPort() < 1
                    || (uri.getPath() != null && !uri.getPath().isEmpty() && !uri.getPath().equals("/"))) {
                throw new IllegalArgumentException("address for " + id + " must look like http://host:port");
            }
            if (peers.put(id, URI.create("http://" + uri.getHost() + ":" + uri.getPort())) != null) {
                throw new IllegalArgumentException("node " + id + " listed twice");
            }
        }
        if (peers.size() % 2 == 0) {
            System.err.println("warning: " + peers.size() + " nodes tolerate no more failures than " + (peers.size() - 1)
                    + "; an odd cluster size is better");
        }
        return peers;
    }

    public static void main(String[] args) throws Exception {
        Options o;
        try {
            o = Options.parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.err.println(Options.USAGE);
            System.exit(2);
            return;
        }
        RaftConfig config = RaftConfig.DEFAULT.withSnapshotThreshold(o.snapshotThreshold());
        RaftServer server = RaftServer.bind(o.id(), o.bind(), o.peers().get(o.id()).getPort(), o.dataDir(), config);
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "raft-shutdown"));
        server.start(o.peers());
        System.out.println(o.id() + " listening on " + o.bind() + ":" + server.port()
                + ", data in " + o.dataDir().toAbsolutePath());
        while (!server.isStopped()) Thread.sleep(500);
        System.exit(1); // the server stopped itself after a fatal error
    }
}
