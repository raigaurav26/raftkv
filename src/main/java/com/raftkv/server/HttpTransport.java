package com.raftkv.server;

import com.raftkv.core.NodeId;
import com.raftkv.rpc.RaftMessage;
import com.raftkv.transport.MessageHandler;
import com.raftkv.transport.Transport;
import com.raftkv.transport.WireCodec;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Sends Raft messages to peers as HTTP POSTs to {@code /raft/rpc}. Sending is asynchronous and
 * best effort, which is all Raft asks of a network: a failed or slow request just means a lost
 * message, and Raft's retries and timeouts cover it. A reply is not the HTTP response; it comes
 * back as a separate message to this node's own {@code /raft/rpc}.
 *
 * <p>At most {@link #MAX_IN_FLIGHT} requests per peer are outstanding; beyond that messages to
 * that peer are dropped instead of piling up in memory while the peer is down or slow.
 */
public final class HttpTransport implements Transport {

    static final String FROM_HEADER = "X-Raft-From";
    static final String RPC_PATH = "/raft/rpc";
    static final int MAX_IN_FLIGHT = 32;

    private final NodeId self;
    private final Map<NodeId, URI> peers;
    private final Executor eventLoop;
    private final HttpClient client;
    private final Duration requestTimeout;
    private final Map<NodeId, AtomicInteger> inFlight = new ConcurrentHashMap<>();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private volatile MessageHandler handler;

    public HttpTransport(NodeId self, Map<NodeId, URI> peers, Executor eventLoop, Duration requestTimeout) {
        this.self = self;
        this.peers = Map.copyOf(peers);
        this.eventLoop = eventLoop;
        this.requestTimeout = requestTimeout;
        this.client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(1))
                .build();
        for (NodeId id : peers.keySet()) inFlight.put(id, new AtomicInteger());
    }

    @Override
    public void register(NodeId node, MessageHandler handler) {
        if (!node.equals(self)) throw new IllegalArgumentException("this transport belongs to " + self);
        this.handler = handler;
    }

    @Override
    public void unregister(NodeId node) {
        this.handler = null;
    }

    @Override
    public void send(NodeId from, NodeId to, RaftMessage message) {
        URI base = peers.get(to);
        AtomicInteger counter = inFlight.get(to);
        if (base == null || counter == null) return;
        if (counter.incrementAndGet() > MAX_IN_FLIGHT) {
            counter.decrementAndGet();
            dropped.incrementAndGet();
            return;
        }
        HttpRequest request = HttpRequest.newBuilder(base.resolve(RPC_PATH))
                .timeout(requestTimeout)
                .header(FROM_HEADER, from.value())
                .header("Content-Type", "application/octet-stream")
                .POST(HttpRequest.BodyPublishers.ofByteArray(WireCodec.encode(message)))
                .build();
        client.sendAsync(request, HttpResponse.BodyHandlers.discarding())
                .whenComplete((response, error) -> {
                    counter.decrementAndGet();
                    if (error != null || response.statusCode() / 100 != 2) failed.incrementAndGet();
                });
    }

    /** Called by the HTTP server for an incoming message; hands it to the node's single thread. */
    void deliver(NodeId from, RaftMessage message) {
        MessageHandler h = handler;
        if (h != null) eventLoop.execute(() -> h.onMessage(from, message));
    }

    public long droppedCount() {
        return dropped.get();
    }

    public long failedCount() {
        return failed.get();
    }
}
