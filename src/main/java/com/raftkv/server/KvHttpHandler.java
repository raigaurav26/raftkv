package com.raftkv.server;

import com.raftkv.node.LeadershipLostException;
import com.raftkv.node.NotLeaderException;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The client API.
 *
 * <pre>
 *   GET    /kv/{key}   200 and the value, or 404          (linearizable: never stale)
 *   PUT    /kv/{key}   the request body is the value; 204 once committed
 *   DELETE /kv/{key}   204 if the key existed, 404 if not
 * </pre>
 *
 * Only the leader serves requests. A follower answers {@code 307 Temporary Redirect} with the
 * leader's address in {@code Location} (HTTP clients repeat the same method and body there), or
 * {@code 503} with {@code Retry-After} while no leader is known. {@code 503} also means the
 * request did not take effect because leadership changed. {@code 504} means the request timed
 * out and <b>may or may not</b> have been applied; retrying a PUT or DELETE is safe because
 * they are idempotent.
 */
final class KvHttpHandler {

    static final int MAX_KEY_CHARS = 256;
    static final int MAX_VALUE_BYTES = 1024 * 1024;

    private final RaftServer server;

    KvHttpHandler(RaftServer server) {
        this.server = server;
    }

    void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            String key = path.startsWith("/kv/") ? path.substring(4) : "";
            if (!validKey(key)) {
                reply(ex, 400, "key must be 1 to " + MAX_KEY_CHARS + " characters without control characters\n");
                return;
            }
            switch (ex.getRequestMethod()) {
                case "GET" -> {
                    drain(ex);
                    await(ex, key, server.get(key), found -> {
                        if (found.isPresent()) send(ex, 200, "text/plain; charset=utf-8", RaftServer.utf8(found.get()));
                        else reply(ex, 404, "not found\n");
                    });
                }
                case "DELETE" -> {
                    drain(ex);
                    await(ex, key, server.delete(key), previous -> {
                        if (previous.isPresent()) noContent(ex);
                        else reply(ex, 404, "not found\n");
                    });
                }
                case "PUT" -> {
                    byte[] body = ex.getRequestBody().readNBytes(MAX_VALUE_BYTES + 1);
                    if (body.length > MAX_VALUE_BYTES) {
                        reply(ex, 413, "value larger than " + MAX_VALUE_BYTES + " bytes\n");
                        return;
                    }
                    String value = decodeUtf8(body);
                    if (value == null) {
                        reply(ex, 400, "value must be valid UTF-8\n");
                        return;
                    }
                    await(ex, key, server.put(key, value), previous -> noContent(ex));
                }
                default -> {
                    ex.getResponseHeaders().set("Allow", "GET, PUT, DELETE");
                    reply(ex, 405, "method not allowed\n");
                }
            }
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            System.err.println("unexpected error in client handler: " + e);
            reply(ex, 500, "internal error\n");
        } finally {
            ex.close();
        }
    }

    private interface Reply<T> {
        void send(T value) throws IOException;
    }

    private <T> void await(HttpExchange ex, String key, CompletableFuture<T> future, Reply<T> onSuccess)
            throws IOException {
        try {
            onSuccess.send(future.get(server.requestTimeout().toMillis(), TimeUnit.MILLISECONDS));
        } catch (TimeoutException e) {
            reply(ex, 504, "timed out; the request may or may not have been applied\n");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            reply(ex, 503, "interrupted\n");
        } catch (java.util.concurrent.ExecutionException e) {
            Throwable cause = RaftServer.unwrap(e);
            if (cause instanceof NotLeaderException nle) {
                Optional<URI> leader = nle.leaderHint().flatMap(server::addressOf);
                if (leader.isPresent()) {
                    ex.getResponseHeaders().set("Location", leader.get().resolve(ex.getRequestURI().getRawPath()).toString());
                    reply(ex, 307, "not the leader\n");
                } else {
                    ex.getResponseHeaders().set("Retry-After", "1");
                    reply(ex, 503, "no leader known yet; retry\n");
                }
            } else if (cause instanceof LeadershipLostException) {
                ex.getResponseHeaders().set("Retry-After", "1");
                reply(ex, 503, "leadership changed before the request finished; it was not applied (retry)\n");
            } else if (cause instanceof RejectedExecutionException) {
                reply(ex, 503, "shutting down\n");
            } else {
                System.err.println("request for key '" + key + "' failed: " + cause);
                reply(ex, 500, "internal error\n");
            }
        }
    }

    static boolean validKey(String key) {
        if (key.isEmpty() || key.length() > MAX_KEY_CHARS) return false;
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c < 0x20 || c == 0x7f) return false;
        }
        return true;
    }

    private static String decodeUtf8(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    private static void drain(HttpExchange ex) throws IOException {
        ex.getRequestBody().readNBytes(MAX_VALUE_BYTES + 1);
    }

    private static void noContent(HttpExchange ex) throws IOException {
        ex.sendResponseHeaders(204, -1);
    }

    static void reply(HttpExchange ex, int status, String text) throws IOException {
        reply(ex, status, "text/plain; charset=utf-8", text);
    }

    static void reply(HttpExchange ex, int status, String contentType, String text) throws IOException {
        send(ex, status, contentType, RaftServer.utf8(text));
    }

    static void send(HttpExchange ex, int status, String contentType, byte[] body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", contentType);
        ex.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        if (body.length > 0) ex.getResponseBody().write(body);
    }
}
