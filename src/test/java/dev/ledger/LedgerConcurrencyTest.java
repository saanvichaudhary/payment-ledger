package dev.ledger;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** Needs PostgreSQL (docker compose up -d postgres). Kafka runs in-process. */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(topics = "transfers")
class LedgerConcurrencyTest {
    @Autowired LedgerService ledger;
    @Autowired JdbcTemplate db;

    private <T> List<Future<T>> inParallel(int count, IntFunction<T> task) throws InterruptedException {
        try (ExecutorService pool = Executors.newFixedThreadPool(32)) {
            List<Callable<T>> calls = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int n = i;
                calls.add(() -> task.apply(n));
            }
            return pool.invokeAll(calls);
        }
    }

    private long account(long balance) {
        return ledger.createAccount("test", balance).id();
    }

    private static String key() {
        return UUID.randomUUID().toString();
    }

    @Test
    void opposingTransfersNeitherDeadlockNorLoseMoney() throws Exception {
        long a = account(10_000), b = account(10_000);
        for (var f : inParallel(1000, i -> i % 2 == 0
                ? ledger.transfer(key(), a, b, 1) : ledger.transfer(key(), b, a, 1))) {
            f.get();
        }
        assertEquals(20_000, ledger.account(a).balance() + ledger.account(b).balance());
        assertEquals(0L, db.queryForObject("SELECT COALESCE(SUM(balance), 0) FROM accounts", Long.class));
    }

    @Test
    void parallelSpendingCannotOverdraw() throws Exception {
        long a = account(100), b = account(0);
        long succeeded = inParallel(50, i -> ledger.transfer(key(), a, b, 10)).stream()
                .filter(f -> f.state() == Future.State.SUCCESS).count();
        assertEquals(10, succeeded);
        assertEquals(0, ledger.account(a).balance());
    }

    @Test
    void sameKeyIsAppliedOnce() throws Exception {
        long a = account(100), b = account(0);
        String key = key();
        List<UUID> ids = new ArrayList<>();
        for (var f : inParallel(50, i -> ledger.transfer(key, a, b, 10))) {
            ids.add(f.get().id());
        }
        assertEquals(1, ids.stream().distinct().count());
        assertEquals(90, ledger.account(a).balance());
    }

    @Test
    void reusingAKeyForADifferentAmountIsRejected() {
        long a = account(100), b = account(0);
        String key = key();
        ledger.transfer(key, a, b, 10);
        assertThrows(LedgerException.class, () -> ledger.transfer(key, a, b, 20));
    }

    @Test
    void outboxDrainsToKafka() throws Exception {
        long a = account(100), b = account(0);
        UUID id = ledger.transfer(key(), a, b, 10).id();
        for (int i = 0; i < 100; i++) {
            if (db.queryForObject("SELECT published_at IS NOT NULL FROM outbox WHERE transfer_id = ?",
                    Boolean.class, id)) {
                return;
            }
            Thread.sleep(100);
        }
        fail("event was not published");
    }
}
