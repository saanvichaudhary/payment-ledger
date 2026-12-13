package dev.ledger;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;

/**
 * Sends transfers over HTTP, SIGKILLs the app mid-run, restarts it, retries every idempotency key and
 * checks that each transfer was applied exactly once, money is conserved and the outbox drains to Kafka.
 * Needs `docker compose up -d` (PostgreSQL and Kafka on localhost).
 */
class CrashRecoveryIT {
    static final int ACCOUNTS = 20, TRANSFERS = 3000, CLIENTS = 32, KILL_AFTER = 800;
    static final long OPENING = 1_000_000;
    static final ObjectMapper JSON = new ObjectMapper();

    record Req(String key, long from, long to, long amount) {}

    final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    /** Returns the transfer id, or throws if the request did not get a 200. */
    String send(String base, Req r) throws Exception {
        var res = http.send(HttpRequest.newBuilder(URI.create(base + "/transfers"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json").header("Idempotency-Key", r.key())
                .POST(HttpRequest.BodyPublishers.ofString(
                        "{\"from\":%d,\"to\":%d,\"amount\":%d}".formatted(r.from(), r.to(), r.amount())))
                .build(), HttpResponse.BodyHandlers.ofString());
        if (res.statusCode() != 200) {
            throw new IllegalStateException(res.statusCode() + " " + res.body());
        }
        return JSON.readTree(res.body()).get("id").asText();
    }

    long createAccount(String base) throws Exception {
        var res = http.send(HttpRequest.newBuilder(URI.create(base + "/accounts"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"owner\":\"crash\",\"openingBalance\":" + OPENING + "}"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(201, res.statusCode(), res.body());
        return JSON.readTree(res.body()).get("id").asLong();
    }

    static Connection db() throws Exception {
        return DriverManager.getConnection("jdbc:postgresql://localhost:5432/ledger", "ledger", "ledger");
    }

    static long count(Connection c, String sql, Object... args) throws Exception {
        try (var st = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) st.setObject(i + 1, args[i]);
            try (var rs = st.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    @Test
    void killMidRunThenRetryAppliesEachTransferExactlyOnce() throws Exception {
        String run = "crash-" + UUID.randomUUID() + "-";
        var log = AppProcess.logFile("crash-recovery");
        var app = new AppProcess(18080, log).start();
        try {
            // Accounts and a deterministic list of transfers between them.
            long[] ids = new long[ACCOUNTS];
            for (int i = 0; i < ACCOUNTS; i++) ids[i] = createAccount(app.base());
            Random rnd = new Random(42);
            List<Req> reqs = new ArrayList<>();
            for (int i = 0; i < TRANSFERS; i++) {
                int f = rnd.nextInt(ACCOUNTS), t = (f + 1 + rnd.nextInt(ACCOUNTS - 1)) % ACCOUNTS;
                reqs.add(new Req(run + i, ids[f], ids[t], 1 + rnd.nextInt(100)));
            }

            // Phase 1: send everything; SIGKILL the app once KILL_AFTER responses have come back.
            String[] firstAnswer = new String[TRANSFERS];
            AtomicInteger done = new AtomicInteger(), failed = new AtomicInteger();
            CountDownLatch killNow = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newFixedThreadPool(CLIENTS)) {
                for (int i = 0; i < TRANSFERS; i++) {
                    int n = i;
                    pool.submit(() -> {
                        try {
                            firstAnswer[n] = send(app.base(), reqs.get(n));
                            if (done.incrementAndGet() >= KILL_AFTER) killNow.countDown();
                        } catch (Exception e) {
                            failed.incrementAndGet();
                        }
                    });
                }
                killNow.await(60, TimeUnit.SECONDS);
                app.kill();
            }
            int acked = (int) Arrays.stream(firstAnswer).filter(Objects::nonNull).count();
            long committed, pendingOutbox;
            try (var c = db()) {
                committed = count(c, "SELECT count(*) FROM transfers WHERE idempotency_key LIKE ?", run + "%");
                pendingOutbox = count(c, "SELECT count(*) FROM outbox o JOIN transfers t ON t.id = o.transfer_id "
                        + "WHERE t.idempotency_key LIKE ? AND o.published_at IS NULL", run + "%");
            }
            System.out.printf("CRASH: acked=%d failed=%d committed=%d committedButUnacked=%d pendingOutbox=%d%n",
                    acked, failed.get(), committed, committed - acked, pendingOutbox);
            assertTrue(acked >= KILL_AFTER && acked < TRANSFERS, "kill must land mid-run");
            assertTrue(failed.get() > 0, "some requests must have been cut off");

            // Phase 2: restart and retry every key with the same body.
            var app2 = new AppProcess(18080, log).start();
            try {
                String[] retryAnswer = new String[TRANSFERS];
                try (ExecutorService pool = Executors.newFixedThreadPool(CLIENTS)) {
                    List<Future<?>> fs = new ArrayList<>();
                    for (int i = 0; i < TRANSFERS; i++) {
                        int n = i;
                        fs.add(pool.submit(() -> retryAnswer[n] = send(app2.base(), reqs.get(n))));
                    }
                    for (var f : fs) f.get();
                }
                for (int i = 0; i < TRANSFERS; i++) {
                    if (firstAnswer[i] != null) {
                        assertEquals(firstAnswer[i], retryAnswer[i], "a retry must return the original transfer");
                    }
                }

                // Expected balances if each request was applied exactly once.
                Map<Long, Long> expected = new HashMap<>();
                for (long id : ids) expected.put(id, OPENING);
                for (Req r : reqs) {
                    expected.merge(r.from(), -r.amount(), Long::sum);
                    expected.merge(r.to(), r.amount(), Long::sum);
                }
                Set<String> transferIds = new HashSet<>(Arrays.asList(retryAnswer));
                try (var c = db()) {
                    String like = run + "%";
                    assertEquals(TRANSFERS, count(c, "SELECT count(*) FROM transfers WHERE idempotency_key LIKE ?", like));
                    assertEquals(TRANSFERS, transferIds.size(), "one distinct transfer per key");
                    assertEquals(0, count(c, "SELECT count(*) FROM (SELECT t.id FROM transfers t "
                            + "LEFT JOIN ledger_entries e ON e.transfer_id = t.id WHERE t.idempotency_key LIKE ? "
                            + "GROUP BY t.id HAVING count(e.id) <> 2 OR sum(e.amount) <> 0) x", like),
                            "every transfer has exactly one debit and one matching credit");
                    assertEquals(0, count(c, "SELECT count(*) FROM (SELECT t.id FROM transfers t "
                            + "LEFT JOIN outbox o ON o.transfer_id = t.id WHERE t.idempotency_key LIKE ? "
                            + "GROUP BY t.id HAVING count(o.id) <> 1) x", like), "exactly one outbox row per transfer");
                    for (long id : ids) {
                        assertEquals(expected.get(id), count(c, "SELECT balance FROM accounts WHERE id = ?", id),
                                "balance of account " + id);
                    }
                    assertEquals(0, count(c, "SELECT COALESCE(sum(balance), 0) FROM accounts"), "money is conserved");
                    assertEquals(0, count(c, "SELECT count(*) FROM (SELECT account_id, amount, balance_after, "
                            + "lag(balance_after, 1, 0::bigint) OVER (PARTITION BY account_id ORDER BY id) AS prev "
                            + "FROM ledger_entries WHERE account_id = ANY(?)) x WHERE prev + amount <> balance_after",
                            c.createArrayOf("bigint", Arrays.stream(ids).boxed().toArray())),
                            "each statement line's running balance follows from the previous line");

                    // Outbox drains after restart.
                    long pending = -1;
                    for (int i = 0; i < 300 && pending != 0; i++) {
                        pending = count(c, "SELECT count(*) FROM outbox o JOIN transfers t ON t.id = o.transfer_id "
                                + "WHERE t.idempotency_key LIKE ? AND o.published_at IS NULL", like);
                        if (pending != 0) Thread.sleep(200);
                    }
                    assertEquals(0, pending, "outbox drained");
                }

                // Every event reached Kafka at least once; duplicates are allowed (at-least-once).
                Map<String, Integer> seen = readTransferEvents(transferIds, Duration.ofSeconds(60));
                assertEquals(transferIds, seen.keySet(), "every transfer event is on the topic");
                long dups = seen.values().stream().filter(n -> n > 1).count();
                System.out.printf("RECOVERY: all %d keys applied once, outbox drained, kafka events=%d, "
                        + "transfers delivered more than once=%d%n", TRANSFERS, transferIds.size(), dups);
            } finally {
                app2.close();
            }
        } finally {
            app.close();
        }
    }

    static Map<String, Integer> readTransferEvents(Set<String> wanted, Duration timeout) throws Exception {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "crash-it-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Map<String, Integer> seen = new HashMap<>();
        try (var consumer = new KafkaConsumer<String, String>(p)) {
            consumer.subscribe(List.of("transfers"));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline && !seen.keySet().containsAll(wanted)) {
                for (var rec : consumer.poll(Duration.ofMillis(500))) {
                    JsonNode ev = JSON.readTree(rec.value());
                    String id = ev.get("transferId").asText();
                    if (wanted.contains(id)) seen.merge(id, 1, Integer::sum);
                }
            }
            // Keep reading until the topic is quiet, so later duplicates are counted too.
            for (var batch = consumer.poll(Duration.ofSeconds(2)); !batch.isEmpty(); batch = consumer.poll(Duration.ofSeconds(2))) {
                for (var rec : batch) {
                    String id = JSON.readTree(rec.value()).get("transferId").asText();
                    if (wanted.contains(id)) seen.merge(id, 1, Integer::sum);
                }
            }
        }
        return seen;
    }
}
