package dev.ledger;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Closed-loop HTTP load test: CLIENTS workers each send POST /transfers back to back with a fresh
 * idempotency key, between random pairs of ACCOUNTS accounts. Reports transfers/s and latency
 * percentiles over the measured window (after warm-up), then how long the outbox takes to drain.
 *
 * Tunables: -Dload.clients=64 -Dload.seconds=30 -Dload.warmup=10 -Dload.accounts=1000
 */
class TransferLoadIT {
    static final int CLIENTS = Integer.getInteger("load.clients", 64);
    static final int SECONDS = Integer.getInteger("load.seconds", 30);
    static final int WARMUP = Integer.getInteger("load.warmup", 10);
    static final int ACCOUNTS = Integer.getInteger("load.accounts", 1000);

    @Test
    void transfersPerSecondAndLatency() throws Exception {
        var app = new AppProcess(18081, AppProcess.logFile("load")).start();
        try (app; var conn = CrashRecoveryIT.db()) {
            HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            String base = app.base();

            long[] ids = new long[ACCOUNTS];
            try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
                List<Future<Long>> fs = new ArrayList<>();
                for (int i = 0; i < ACCOUNTS; i++) {
                    fs.add(pool.submit(() -> {
                        var res = http.send(HttpRequest.newBuilder(URI.create(base + "/accounts"))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString("{\"owner\":\"load\",\"openingBalance\":100000000}"))
                                .build(), HttpResponse.BodyHandlers.ofString());
                        assertEquals(201, res.statusCode());
                        return CrashRecoveryIT.JSON.readTree(res.body()).get("id").asLong();
                    }));
                }
                for (int i = 0; i < ACCOUNTS; i++) ids[i] = fs.get(i).get();
            }

            String run = "load-" + UUID.randomUUID() + "-";
            AtomicLong seq = new AtomicLong();
            AtomicBoolean measuring = new AtomicBoolean(), stop = new AtomicBoolean();
            Map<Integer, AtomicLong> statuses = new ConcurrentHashMap<>();
            AtomicLong errors = new AtomicLong();
            List<long[]> perClient = Collections.synchronizedList(new ArrayList<>());

            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int c = 0; c < CLIENTS; c++) {
                    pool.submit(() -> {
                        long[] lat = new long[1 << 20];
                        int n = 0;
                        var rnd = ThreadLocalRandom.current();
                        while (!stop.get()) {
                            int f = rnd.nextInt(ACCOUNTS), t = (f + 1 + rnd.nextInt(ACCOUNTS - 1)) % ACCOUNTS;
                            var req = HttpRequest.newBuilder(URI.create(base + "/transfers"))
                                    .header("Content-Type", "application/json")
                                    .header("Idempotency-Key", run + seq.incrementAndGet())
                                    .POST(HttpRequest.BodyPublishers.ofString("{\"from\":%d,\"to\":%d,\"amount\":%d}"
                                            .formatted(ids[f], ids[t], 1 + rnd.nextInt(1000))))
                                    .build();
                            long t0 = System.nanoTime();
                            int status;
                            try {
                                status = http.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
                            } catch (Exception e) {
                                errors.incrementAndGet();
                                continue;
                            }
                            long took = System.nanoTime() - t0;
                            if (measuring.get()) {
                                statuses.computeIfAbsent(status, k -> new AtomicLong()).incrementAndGet();
                                if (n < lat.length) lat[n++] = took;
                            }
                        }
                        perClient.add(Arrays.copyOf(lat, n));
                        return null;
                    });
                }
                Thread.sleep(WARMUP * 1000L);
                measuring.set(true);
                long t0 = System.nanoTime();
                Thread.sleep(SECONDS * 1000L);
                measuring.set(false);
                double elapsed = (System.nanoTime() - t0) / 1e9;
                stop.set(true);
                pool.shutdown();
                pool.awaitTermination(30, TimeUnit.SECONDS);

                long[] all = perClient.stream().flatMapToLong(Arrays::stream).sorted().toArray();
                long ok = statuses.getOrDefault(200, new AtomicLong()).get();
                long backlog = CrashRecoveryIT.count(conn, "SELECT count(*) FROM outbox WHERE published_at IS NULL");
                long drainStart = System.nanoTime();
                while (CrashRecoveryIT.count(conn, "SELECT count(*) FROM outbox WHERE published_at IS NULL") > 0
                        && System.nanoTime() - drainStart < 300e9) {
                    Thread.sleep(100);
                }
                double drain = (System.nanoTime() - drainStart) / 1e9;

                System.out.printf("LOAD: clients=%d accounts=%d window=%.1fs ok=%d statuses=%s ioErrors=%d%n",
                        CLIENTS, ACCOUNTS, elapsed, ok, statuses, errors.get());
                System.out.printf("LOAD: throughput=%.0f transfers/s  p50=%.1fms p95=%.1fms p99=%.1fms max=%.1fms%n",
                        ok / elapsed, pct(all, 50), pct(all, 95), pct(all, 99), all[all.length - 1] / 1e6);
                System.out.printf("LOAD: outbox backlog when load stopped=%d, drained in %.1fs%n", backlog, drain);

                assertEquals(Set.of(200), statuses.keySet(), "only successful transfers expected");
                assertEquals(0, errors.get());
                assertEquals(0, CrashRecoveryIT.count(conn, "SELECT COALESCE(sum(balance), 0) FROM accounts"));
            }
        }
    }

    static double pct(long[] sorted, double p) {
        return sorted[(int) Math.min(sorted.length - 1, Math.ceil(p / 100 * sorted.length) - 1)] / 1e6;
    }
}
