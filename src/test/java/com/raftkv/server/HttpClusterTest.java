package com.raftkv.server;

import com.raftkv.core.NodeId;
import com.raftkv.node.RaftConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Three real servers in this JVM, each with its own port, files and event loop, talking to each
 * other and to the test over HTTP. Time is real (10 ms ticks), so waits poll with generous limits.
 */
@Timeout(120)
class HttpClusterTest {

    @TempDir
    Path dir;

    private final HttpClient client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    private final List<RaftServer> servers = new ArrayList<>();
    private final List<NodeId> ids = new ArrayList<>();
    private final Map<NodeId, URI> addresses = new LinkedHashMap<>();
    private final Map<NodeId, Path> dataDirs = new LinkedHashMap<>();
    private Duration requestTimeout = Duration.ofSeconds(5);

    @AfterEach
    void stopAll() {
        for (RaftServer s : servers) if (s != null) s.close();
    }

    // ------------------------------------------------------------ cluster control

    private void startCluster(int size) throws IOException {
        for (int i = 1; i <= size; i++) ids.add(NodeId.of("n" + i));
        for (NodeId id : ids) {
            Path data = dir.resolve(id.value());
            dataDirs.put(id, data);
            RaftServer s = RaftServer.bind(id, "127.0.0.1", 0, data, RaftConfig.DEFAULT, 10, requestTimeout);
            servers.add(s);
            addresses.put(id, URI.create("http://127.0.0.1:" + s.port()));
        }
        for (RaftServer s : servers) s.start(addresses);
    }

    private void stop(int i) {
        servers.get(i).close();
        servers.set(i, null);
    }

    private void restart(int i) throws IOException {
        NodeId id = ids.get(i);
        RaftServer s = RaftServer.bind(id, "127.0.0.1", addresses.get(id).getPort(), dataDirs.get(id),
                RaftConfig.DEFAULT, 10, requestTimeout);
        servers.set(i, s);
        s.start(addresses);
    }

    private List<Integer> up() {
        List<Integer> up = new ArrayList<>();
        for (int i = 0; i < servers.size(); i++) if (servers.get(i) != null) up.add(i);
        return up;
    }

    // ------------------------------------------------------------ HTTP helpers

    private HttpResponse<String> send(String method, URI uri, String body) throws IOException, InterruptedException {
        HttpRequest.Builder b = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(15));
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return client.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private URI kvUri(int node, String key) {
        return addresses.get(ids.get(node)).resolve("/kv/" + key);
    }

    private static String field(String json, String name) {
        Matcher m = Pattern.compile("\"" + name + "\":(\"[^\"]*\"|[^,}]*)").matcher(json);
        assertTrue(m.find(), name + " in " + json);
        return m.group(1).replace("\"", "");
    }

    private Optional<String> statusField(int node, String name) {
        try {
            HttpResponse<String> r = send("GET", addresses.get(ids.get(node)).resolve("/status"), null);
            return r.statusCode() == 200 ? Optional.of(field(r.body(), name)) : Optional.empty();
        } catch (IOException | InterruptedException e) {
            return Optional.empty();
        }
    }

    private void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(50);
        }
        fail("timed out waiting for " + what);
    }

    /** The one node every running node agrees is the leader. */
    private int awaitLeader() throws InterruptedException {
        int[] found = {-1};
        await("a leader", () -> {
            List<Integer> leaders = new ArrayList<>();
            for (int i : up()) if (statusField(i, "role").equals(Optional.of("LEADER"))) leaders.add(i);
            if (leaders.size() != 1) return false;
            String leaderId = ids.get(leaders.get(0)).value();
            for (int i : up()) {
                if (!statusField(i, "leader").equals(Optional.of(leaderId))) return false;
            }
            found[0] = leaders.get(0);
            return true;
        });
        return found[0];
    }

    /** A leader that stayed the same for a while, so a slow machine's late election does not unseat it mid-test. */
    private int awaitStableLeader() throws InterruptedException {
        while (true) {
            int leader = awaitLeader();
            Thread.sleep(600);
            if (awaitLeader() == leader) return leader;
        }
    }

    /**
     * Like a real client: tries a node, follows 307 to the leader, retries on 503, until it gets
     * an answer that is neither. A 504 is returned as is (the outcome is unknown).
     */
    private HttpResponse<String> request(String method, String key, String body) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        URI target = kvUri(up().get(0), key);
        int hops = 0;
        while (System.nanoTime() < deadline) {
            HttpResponse<String> r;
            try {
                r = send(method, target, body);
            } catch (IOException e) { // that node is down: try another
                target = kvUri(up().get((hops++) % up().size()), key);
                Thread.sleep(50);
                continue;
            }
            if (r.statusCode() == 307) {
                target = URI.create(r.headers().firstValue("Location").orElseThrow());
            } else if (r.statusCode() == 503) {
                Thread.sleep(100);
                target = kvUri(up().get((hops++) % up().size()), key);
            } else {
                return r;
            }
        }
        throw new AssertionError("no answer for " + method + " " + key);
    }

    private void put(String key, String value) throws Exception {
        assertEquals(204, request("PUT", key, value).statusCode(), "PUT " + key);
    }

    private void assertValue(String key, String expected) throws Exception {
        HttpResponse<String> r = request("GET", key, null);
        assertEquals(200, r.statusCode(), "GET " + key);
        assertEquals(expected, r.body());
    }

    // ------------------------------------------------------------ tests

    @Test
    void putGetDeleteOverHttp() throws Exception {
        startCluster(3);
        int leader = awaitLeader();

        assertEquals(404, send("GET", kvUri(leader, "color"), null).statusCode());
        assertEquals(204, send("PUT", kvUri(leader, "color"), "blue").statusCode());
        HttpResponse<String> got = send("GET", kvUri(leader, "color"), null);
        assertEquals(200, got.statusCode());
        assertEquals("blue", got.body());
        assertTrue(got.headers().firstValue("Content-Type").orElse("").startsWith("text/plain"));

        assertEquals(204, send("PUT", kvUri(leader, "color"), "ünï ✓ 値").statusCode(), "overwrite");
        assertEquals("ünï ✓ 値", send("GET", kvUri(leader, "color"), null).body());
        assertEquals(204, send("PUT", kvUri(leader, "empty"), "").statusCode());
        HttpResponse<String> empty = send("GET", kvUri(leader, "empty"), null);
        assertEquals(200, empty.statusCode());
        assertEquals("", empty.body());

        assertEquals(204, send("DELETE", kvUri(leader, "color"), null).statusCode());
        assertEquals(404, send("GET", kvUri(leader, "color"), null).statusCode());
        assertEquals(404, send("DELETE", kvUri(leader, "color"), null).statusCode(), "deleting a missing key");
        assertEquals(204, send("PUT", kvUri(leader, "a%20b"), "spaces in keys are fine when encoded").statusCode());
        assertEquals("spaces in keys are fine when encoded", send("GET", kvUri(leader, "a%20b"), null).body());
    }

    @Test
    void followersRedirectToTheLeader() throws Exception {
        startCluster(3);
        int leader = awaitLeader();
        int follower = up().stream().filter(i -> i != leader).findFirst().orElseThrow();

        for (String method : List.of("GET", "PUT", "DELETE")) {
            HttpResponse<String> r = send(method, kvUri(follower, "k"), method.equals("PUT") ? "v" : null);
            assertEquals(307, r.statusCode(), method);
            assertEquals(kvUri(leader, "k").toString(), r.headers().firstValue("Location").orElseThrow(), method);
        }
        put("k", "v");
        assertValue("k", "v");

        // A stock HTTP client that follows redirects repeats the method and body at the leader.
        HttpClient following = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NORMAL).build();
        HttpResponse<String> viaFollower = following.send(HttpRequest.newBuilder(kvUri(follower, "via"))
                .PUT(HttpRequest.BodyPublishers.ofString("redirected")).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(204, viaFollower.statusCode());
        assertValue("via", "redirected");
    }

    @Test
    void allNodesEndUpWithTheSameData() throws Exception {
        startCluster(3);
        awaitLeader();
        for (int i = 0; i < 30; i++) put("k" + i, "v" + i);
        await("every node to apply every write", () -> {
            for (int n : up()) {
                if (!statusField(n, "keys").equals(Optional.of("30"))) return false;
            }
            return true;
        });
        String applied = statusField(0, "lastApplied").orElseThrow();
        for (int n : up()) assertEquals(Optional.of(applied), statusField(n, "lastApplied"));
    }

    @Test
    void statusReportsTheNode() throws Exception {
        startCluster(3);
        int leader = awaitLeader();
        HttpResponse<String> r = send("GET", addresses.get(ids.get(leader)).resolve("/status"), null);
        assertEquals(200, r.statusCode());
        assertTrue(r.headers().firstValue("Content-Type").orElse("").startsWith("application/json"));
        assertEquals(ids.get(leader).value(), field(r.body(), "id"));
        assertEquals("LEADER", field(r.body(), "role"));
        assertTrue(Long.parseLong(field(r.body(), "term")) >= 1);
        assertEquals(ids.get(leader).value(), field(r.body(), "leader"));
        assertEquals(405, send("POST", addresses.get(ids.get(leader)).resolve("/status"), "").statusCode());
    }

    @Test
    void badRequestsAreRejected() throws Exception {
        startCluster(3);
        int leader = awaitLeader();
        assertEquals(400, send("GET", addresses.get(ids.get(leader)).resolve("/kv/"), null).statusCode(), "empty key");
        assertEquals(400, send("PUT", kvUri(leader, "k".repeat(257)), "v").statusCode(), "key too long");
        assertEquals(204, send("PUT", kvUri(leader, "k".repeat(256)), "v").statusCode(), "longest allowed key");
        assertEquals(400, send("PUT", kvUri(leader, "bad%01key"), "v").statusCode(), "control character in key");

        assertEquals(413, send("PUT", kvUri(leader, "big"), "x".repeat(1024 * 1024 + 1)).statusCode());
        assertEquals(204, send("PUT", kvUri(leader, "big"), "x".repeat(1024 * 1024)).statusCode(), "largest allowed value");

        HttpRequest badUtf8 = HttpRequest.newBuilder(kvUri(leader, "bin"))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(new byte[]{(byte) 0xff, (byte) 0xfe})).build();
        assertEquals(400, client.send(badUtf8, HttpResponse.BodyHandlers.ofString()).statusCode());

        HttpResponse<String> post = send("POST", kvUri(leader, "k"), "v");
        assertEquals(405, post.statusCode());
        assertEquals("GET, PUT, DELETE", post.headers().firstValue("Allow").orElse(""));
        assertEquals(404, send("GET", addresses.get(ids.get(leader)).resolve("/nothing"), null).statusCode());
        assertEquals(404, send("GET", kvUri(leader, "never-written"), null).statusCode(), "still healthy afterwards");
    }

    @Test
    void theRaftEndpointRejectsGarbageAndStrangers() throws Exception {
        startCluster(3);
        int leader = awaitLeader();
        URI rpc = addresses.get(ids.get(leader)).resolve("/raft/rpc");

        java.util.function.BiFunction<String, byte[], Integer> post = (from, body) -> {
            try {
                HttpRequest.Builder b = HttpRequest.newBuilder(rpc)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body));
                if (from != null) b.header("X-Raft-From", from);
                return client.send(b.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
            } catch (IOException | InterruptedException e) {
                throw new AssertionError(e);
            }
        };
        byte[] valid = com.raftkv.transport.WireCodec.encode(new com.raftkv.rpc.VoteResponse(1, false));
        byte[] junk = {1, 2, 3, 4, 5};
        String other = ids.stream().filter(id -> !id.equals(ids.get(leader))).findFirst().orElseThrow().value();

        assertEquals(400, post.apply(other, junk), "garbage body");
        assertEquals(400, post.apply(other, new byte[0]), "empty body");
        assertEquals(400, post.apply(null, valid), "no sender");
        assertEquals(400, post.apply("not a name!", valid), "malformed sender");
        assertEquals(403, post.apply("stranger", valid), "sender that is not in the cluster");
        assertEquals(403, post.apply(ids.get(leader).value(), valid), "a node cannot message itself");
        assertEquals(204, post.apply(other, valid), "a well-formed message from a member is accepted");
        assertEquals(405, send("GET", rpc, null).statusCode());

        put("still", "works");
        assertValue("still", "works");
        assertEquals(leader, awaitLeader(), "nothing above disturbed the cluster");
    }

    @Test
    void clusterSurvivesLosingTheLeader() throws Exception {
        startCluster(3);
        int leader = awaitLeader();
        for (int i = 0; i < 10; i++) put("k" + i, "v" + i);

        stop(leader);
        int next = awaitLeader();
        assertNotEquals(leader, next);
        for (int i = 0; i < 10; i++) assertValue("k" + i, "v" + i);
        put("after", "failover");
        assertValue("after", "failover");

        restart(leader);
        awaitLeader();
        await("the restarted node to catch up", () -> statusField(leader, "keys").equals(Optional.of("11")));
        assertEquals(statusField(next, "lastApplied"), statusField(leader, "lastApplied"));
    }

    @Test
    void wholeClusterRestartKeepsTheData() throws Exception {
        startCluster(3);
        awaitLeader();
        for (int i = 0; i < 15; i++) put("k" + i, "v" + i);
        assertEquals(204, request("DELETE", "k3", null).statusCode());

        for (int i = 0; i < 3; i++) stop(i);
        for (int i = 0; i < 3; i++) restart(i);
        awaitLeader();
        for (int i = 0; i < 15; i++) {
            if (i == 3) assertEquals(404, request("GET", "k3", null).statusCode());
            else assertValue("k" + i, "v" + i);
        }
    }

    @Test
    void aLeaderWithoutAMajorityNeverAnswersAndNeverClaimsSuccess() throws Exception {
        requestTimeout = Duration.ofSeconds(1);
        startCluster(3);
        int leader = awaitStableLeader();
        put("before", "ok");
        List<Integer> others = up().stream().filter(i -> i != leader).toList();
        stop(others.get(0));
        stop(others.get(1));

        assertEquals(504, send("PUT", kvUri(leader, "lonely"), "x").statusCode(),
                "the write cannot commit; the outcome is reported as unknown");
        assertEquals(504, send("GET", kvUri(leader, "before"), null).statusCode(),
                "a read cannot be confirmed without a majority, so it is refused rather than served stale");

        restart(others.get(0));
        awaitLeader();
        // The timed-out write stayed in the leader's log and commits once a majority is back.
        await("the timed-out write to take effect", () -> {
            try {
                HttpResponse<String> r = request("GET", "lonely", null);
                return r.statusCode() == 200 && r.body().equals("x");
            } catch (Exception e) {
                return false;
            }
        });
    }
}
