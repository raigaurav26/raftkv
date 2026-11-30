package com.raftkv.server;

import com.raftkv.core.NodeId;
import com.raftkv.kv.KvService;
import com.raftkv.kv.KvStateMachine;
import com.raftkv.node.LeadershipLostException;
import com.raftkv.node.NodeListener;
import com.raftkv.node.NotLeaderException;
import com.raftkv.node.RaftConfig;
import com.raftkv.node.RaftNode;
import com.raftkv.rpc.RaftMessage;
import com.raftkv.storage.FileRaftLog;
import com.raftkv.storage.FileSnapshotStore;
import com.raftkv.storage.FileStateStore;
import com.raftkv.transport.WireCodec;
import com.raftkv.transport.WireFormatException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * One running Raft server: the consensus node, its files, an HTTP listener and a clock.
 *
 * <p>Threading follows one rule: <b>everything that touches the {@link RaftNode} runs on a single
 * thread</b> (the "event loop"). The clock ticks on it, incoming Raft messages are queued onto it,
 * and client requests are handed to it. The HTTP threads only decode, queue and wait. That keeps
 * the consensus code free of locks, exactly as it ran in the tests.
 *
 * <p>Start-up is two steps so tests can use free ports: {@link #bind} opens the port, and
 * {@link #start} supplies the peers' addresses and begins running. If anything fails in a way
 * that could leave the node's state doubtful (a disk error, an unexpected exception) the server
 * stops itself rather than carry on; a restart recovers from the files.
 */
public final class RaftServer implements AutoCloseable {

    static {
        // The JDK server writes headers and body separately; with Nagle on, a keep-alive client sees
        // a 40 ms delayed-ACK stall on every response that has a body (reads took 44 ms for 1 ms of work).
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }


    static final int MAX_RPC_BYTES = 64 * 1024 * 1024;

    private final NodeId id;
    private final HttpServer http;
    private final Path dataDir;
    private final RaftConfig config;
    private final int tickMillis;
    private final ScheduledExecutorService loop;
    private final ExecutorService httpThreads;
    private final Duration requestTimeout;

    private volatile Map<NodeId, URI> peers;
    private volatile HttpTransport transport;
    private volatile boolean stopped;
    private ScheduledFuture<?> ticker;

    // Touched only on the event loop after start().
    private RaftNode node;
    private FileRaftLog log;
    private KvService kv;
    private KvStateMachine store;

    private RaftServer(NodeId id, HttpServer http, Path dataDir, RaftConfig config, int tickMillis,
                       Duration requestTimeout) {
        this.id = id;
        this.http = http;
        this.dataDir = dataDir;
        this.config = config;
        this.tickMillis = tickMillis;
        this.requestTimeout = requestTimeout;
        this.loop = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-loop-" + id);
            t.setDaemon(true);
            return t;
        });
        // One virtual thread per request. Client handlers block until their entry commits, and the
        // replies that let it commit arrive as /raft/rpc requests on the same server, so a small
        // fixed pool starves itself under load (16 concurrent writers stalled it for 5 s each).
        this.httpThreads = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("raft-http-" + id + "-", 0).factory());
    }

    /** Opens the listening port ({@code port} 0 picks a free one). Nothing runs until {@link #start}. */
    public static RaftServer bind(NodeId id, String host, int port, Path dataDir, RaftConfig config,
                                  int tickMillis, Duration requestTimeout) throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress(host, port), 0);
        return new RaftServer(id, http, dataDir, config, tickMillis, requestTimeout);
    }

    public static RaftServer bind(NodeId id, String host, int port, Path dataDir, RaftConfig config)
            throws IOException {
        return bind(id, host, port, dataDir, config, 10, Duration.ofSeconds(5));
    }

    public int port() {
        return http.getAddress().getPort();
    }

    public NodeId id() {
        return id;
    }

    /** Opens the files (recovering any earlier state), starts the clock and begins serving. */
    public void start(Map<NodeId, URI> peerAddresses) {
        if (peers != null) throw new IllegalStateException("already started");
        Map<NodeId, URI> others = new java.util.HashMap<>(peerAddresses);
        others.remove(id);
        this.peers = Map.copyOf(others);
        this.transport = new HttpTransport(id, peers, task -> loop.execute(() -> guarded(task)), Duration.ofSeconds(2));

        log = new FileRaftLog(dataDir.resolve("raft.log"));
        store = new KvStateMachine();
        node = new RaftNode(id, peers.keySet(), transport, log,
                new FileStateStore(dataDir.resolve("state")), store,
                new FileSnapshotStore(dataDir.resolve("snapshot")), config,
                new Random(), NodeListener.NONE);
        kv = new KvService(node, store);

        http.setExecutor(httpThreads);
        http.createContext("/kv/", new KvHttpHandler(this)::handle);
        http.createContext("/status", this::handleStatus);
        http.createContext(HttpTransport.RPC_PATH, this::handleRpc);
        http.start();
        ticker = loop.scheduleAtFixedRate(() -> guarded(node::tick), tickMillis, tickMillis, TimeUnit.MILLISECONDS);
    }

    /** Runs {@code task} on the event loop; an unexpected failure stops the server (fail-stop). */
    private void guarded(Runnable task) {
        try {
            task.run();
        } catch (Throwable t) {
            fatal(t);
            throw new RuntimeException(t); // also cancels the periodic tick
        }
    }

    private void fatal(Throwable t) {
        System.err.println(id + ": fatal error, stopping: " + t);
        t.printStackTrace();
        new Thread(this::close, "raft-shutdown-" + id).start();
    }

    // ------------------------------------------------------------ client operations

    CompletableFuture<Optional<String>> get(String key) {
        return onLoop(() -> kv.get(key));
    }

    CompletableFuture<Optional<String>> put(String key, String value) {
        return onLoop(() -> kv.put(key, value));
    }

    CompletableFuture<Optional<String>> delete(String key) {
        return onLoop(() -> kv.delete(key));
    }

    Optional<URI> addressOf(NodeId node) {
        return node.equals(id) ? Optional.empty() : Optional.ofNullable(peers.get(node));
    }

    Duration requestTimeout() {
        return requestTimeout;
    }

    private <T> CompletableFuture<T> onLoop(Supplier<CompletableFuture<T>> operation) {
        CompletableFuture<T> out = new CompletableFuture<>();
        try {
            loop.execute(() -> {
                try {
                    operation.get().whenComplete((value, error) -> {
                        if (error == null) out.complete(value);
                        else out.completeExceptionally(unwrap(error));
                    });
                } catch (Throwable t) {
                    // Known failures arrive as failed futures; anything thrown is unexpected.
                    fatal(t);
                    out.completeExceptionally(t);
                }
            });
        } catch (RejectedExecutionException e) {
            out.completeExceptionally(e);
        }
        return out;
    }

    static Throwable unwrap(Throwable t) {
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    // ------------------------------------------------------------ /status

    private void handleStatus(HttpExchange ex) throws IOException {
        try {
            if (!ex.getRequestMethod().equals("GET")) {
                KvHttpHandler.reply(ex, 405, "method not allowed\n");
                return;
            }
            CompletableFuture<String> status = new CompletableFuture<>();
            loop.execute(() -> status.complete(statusJson()));
            KvHttpHandler.reply(ex, 200, "application/json", status.get(5, TimeUnit.SECONDS) + "\n");
        } catch (RejectedExecutionException e) {
            KvHttpHandler.reply(ex, 503, "shutting down\n");
        } catch (Exception e) {
            KvHttpHandler.reply(ex, 500, "internal error\n");
        } finally {
            ex.close();
        }
    }

    private String statusJson() {
        String leader = node.leaderId().map(l -> "\"" + l + "\"").orElse("null");
        return "{\"id\":\"" + id + "\",\"role\":\"" + node.role() + "\",\"term\":" + node.term()
                + ",\"leader\":" + leader + ",\"commitIndex\":" + node.commitIndex()
                + ",\"lastApplied\":" + node.lastApplied() + ",\"snapshotIndex\":" + node.snapshotIndex()
                + ",\"logLastIndex\":" + node.log().lastIndex() + ",\"keys\":" + store.size() + "}";
    }

    // ------------------------------------------------------------ /raft/rpc

    private void handleRpc(HttpExchange ex) throws IOException {
        try {
            if (!ex.getRequestMethod().equals("POST")) {
                KvHttpHandler.reply(ex, 405, "method not allowed\n");
                return;
            }
            String fromHeader = ex.getRequestHeaders().getFirst(HttpTransport.FROM_HEADER);
            NodeId from;
            try {
                from = NodeId.of(fromHeader == null ? "" : fromHeader);
            } catch (IllegalArgumentException e) {
                KvHttpHandler.reply(ex, 400, "bad sender\n");
                return;
            }
            Map<NodeId, URI> known = peers;
            if (known == null || transport == null) {
                KvHttpHandler.reply(ex, 503, "starting\n");
                return;
            }
            if (!known.containsKey(from)) {
                KvHttpHandler.reply(ex, 403, "unknown sender\n");
                return;
            }
            byte[] body = ex.getRequestBody().readNBytes(MAX_RPC_BYTES + 1);
            if (body.length > MAX_RPC_BYTES) {
                KvHttpHandler.reply(ex, 413, "message too large\n");
                return;
            }
            RaftMessage message;
            try {
                message = WireCodec.decode(body);
            } catch (WireFormatException e) {
                KvHttpHandler.reply(ex, 400, "bad message\n");
                return;
            }
            transport.deliver(from, message);
            ex.sendResponseHeaders(204, -1);
        } catch (RejectedExecutionException e) {
            KvHttpHandler.reply(ex, 503, "shutting down\n");
        } finally {
            ex.close();
        }
    }

    // ------------------------------------------------------------ lifecycle

    /** Stops serving and closes the files. A later {@link #bind} on the same directory recovers. */
    @Override
    public void close() {
        if (stopped) return;
        stopped = true;
        if (ticker != null) ticker.cancel(false);
        http.stop(0);
        httpThreads.shutdownNow();
        loop.shutdown();
        try {
            loop.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (log != null) log.close();
    }

    public boolean isStopped() {
        return stopped;
    }

    static boolean isRetryable(Throwable t) {
        return t instanceof NotLeaderException || t instanceof LeadershipLostException
                || t instanceof RejectedExecutionException;
    }

    static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
