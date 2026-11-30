package com.raftkv.bench;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Closed-loop HTTP load generator for a running cluster: N clients each send one request at a
 * time for a fixed duration and record latency. Redirects to the leader are followed.
 *
 * <pre>
 * java -cp target/classes com.raftkv.bench.Bench --url http://127.0.0.1:8081 \
 *     --clients 16 --seconds 10 --mode write|read|mixed --value-bytes 100
 * </pre>
 */
public final class Bench {

    public static void main(String[] args) throws Exception {
        String url = "http://127.0.0.1:8081";
        int clients = 16, seconds = 10, valueBytes = 100;
        String mode = "write";
        for (int i = 0; i + 1 < args.length; i += 2) {
            switch (args[i]) {
                case "--url" -> url = args[i + 1];
                case "--clients" -> clients = Integer.parseInt(args[i + 1]);
                case "--seconds" -> seconds = Integer.parseInt(args[i + 1]);
                case "--mode" -> mode = args[i + 1];
                case "--value-bytes" -> valueBytes = Integer.parseInt(args[i + 1]);
                default -> throw new IllegalArgumentException("unknown option " + args[i]);
            }
        }
        if (!List.of("write", "read", "mixed").contains(mode)) throw new IllegalArgumentException("bad --mode");

        HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.ALWAYS).connectTimeout(Duration.ofSeconds(2)).build();
        String body = "x".repeat(valueBytes);
        int keys = 1000;

        // Seed the keys so reads find something, and wait until the cluster has a leader.
        for (int k = 0; k < keys; k++) {
            put(http, url, k, body, 100);
        }

        long endAt = System.nanoTime() + seconds * 1_000_000_000L;
        AtomicLong errors = new AtomicLong();
        List<long[]> perClient = new ArrayList<>();
        List<Future<?>> done = new ArrayList<>();
        final String m = mode;
        final String base = url;
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int c = 0; c < clients; c++) {
                long[] lat = new long[4_000_000];
                perClient.add(lat);
                done.add(pool.submit(() -> {
                    int n = 0;
                    var rnd = ThreadLocalRandom.current();
                    while (System.nanoTime() < endAt && n < lat.length - 1) {
                        int k = rnd.nextInt(keys);
                        boolean write = m.equals("write") || (m.equals("mixed") && rnd.nextInt(10) < 3);
                        long t0 = System.nanoTime();
                        try {
                            int code = write ? put(http, base, k, body, 1) : get(http, base, k);
                            if (code / 100 != 2) errors.incrementAndGet();
                            else lat[n++] = System.nanoTime() - t0;
                        } catch (Exception e) {
                            errors.incrementAndGet();
                        }
                    }
                    lat[lat.length - 1] = n;
                }));
            }
            for (Future<?> f : done) f.get();
        }

        long total = 0;
        for (long[] l : perClient) total += l[l.length - 1];
        long[] all = new long[(int) total];
        int p = 0;
        for (long[] l : perClient) {
            int n = (int) l[l.length - 1];
            System.arraycopy(l, 0, all, p, n);
            p += n;
        }
        Arrays.sort(all);
        System.out.printf("mode=%s clients=%d value=%dB duration=%ds%n", mode, clients, valueBytes, seconds);
        System.out.printf("ok=%d errors=%d throughput=%.0f ops/s%n", total, errors.get(), total / (double) seconds);
        if (total > 0) {
            System.out.printf("latency ms: p50=%.2f p95=%.2f p99=%.2f max=%.2f%n",
                    ms(all[(int) (total * 0.50)]), ms(all[(int) Math.min(total - 1, total * 0.95)]),
                    ms(all[(int) Math.min(total - 1, total * 0.99)]), ms(all[(int) total - 1]));
        }
    }

    private static double ms(long nanos) {
        return nanos / 1e6;
    }

    private static int put(HttpClient http, String base, int k, String body, int retries) throws Exception {
        Exception last = null;
        for (int i = 0; i < retries; i++) {
            try {
                HttpResponse<Void> r = http.send(HttpRequest.newBuilder(URI.create(base + "/kv/k" + k))
                        .PUT(HttpRequest.BodyPublishers.ofString(body)).timeout(Duration.ofSeconds(5)).build(),
                        HttpResponse.BodyHandlers.discarding());
                if (r.statusCode() / 100 == 2 || retries == 1) return r.statusCode();
            } catch (Exception e) {
                last = e;
            }
            Thread.sleep(100);
        }
        if (last != null) throw last;
        throw new IllegalStateException("cluster not ready");
    }

    private static int get(HttpClient http, String base, int k) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(base + "/kv/k" + k)).GET()
                .timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
