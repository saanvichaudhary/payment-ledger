package dev.ledger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class LedgerService {
    private static final long SYSTEM = 0;

    public record Account(long id, String owner, long balance) {}
    public record Transfer(UUID id, long from, long to, long amount) {}
    public record Entry(long id, UUID transferId, long amount, long balanceAfter) {}

    private final JdbcTemplate db;

    public LedgerService(JdbcTemplate db) {
        this.db = db;
    }

    @Transactional
    public Account createAccount(String owner, long openingBalance) {
        if (owner == null || owner.isBlank() || openingBalance < 0) {
            throw new LedgerException(HttpStatus.BAD_REQUEST, "owner required, balance must not be negative");
        }
        long id = db.queryForObject("INSERT INTO accounts (owner) VALUES (?) RETURNING id", Long.class, owner);
        if (openingBalance > 0) {
            post(null, SYSTEM, id, openingBalance);
        }
        return new Account(id, owner, openingBalance);
    }

    @Transactional
    public Transfer transfer(String key, long from, long to, long amount) {
        if (key.isBlank() || from == to || from == SYSTEM || to == SYSTEM || amount <= 0) {
            throw new LedgerException(HttpStatus.BAD_REQUEST, "invalid transfer");
        }
        return post(key, from, to, amount);
    }

    /** Runs inside the caller's transaction: either every write below commits, or none does. */
    private Transfer post(String key, long from, long to, long amount) {
        // 1. Lock both rows, always lowest id first, so A->B and B->A cannot deadlock.
        Map<Long, Long> balances = new HashMap<>();
        db.query("SELECT id, balance FROM accounts WHERE id IN (?, ?) ORDER BY id FOR NO KEY UPDATE",
                rs -> { balances.put(rs.getLong("id"), rs.getLong("balance")); }, from, to);
        if (balances.size() != 2) {
            throw new LedgerException(HttpStatus.NOT_FOUND, "account not found");
        }

        // 2. Claim the idempotency key. A concurrent duplicate waits here until we commit or roll back.
        UUID id = UUID.randomUUID();
        int claimed = db.update("INSERT INTO transfers (id, idempotency_key, from_account, to_account, amount) "
                + "VALUES (?, ?, ?, ?, ?) ON CONFLICT (idempotency_key) DO NOTHING", id, key, from, to, amount);
        if (claimed == 0) {
            return replay(key, from, to, amount);
        }

        // 3. Check funds after the replay check, so a retry of a successful transfer still succeeds.
        if (from != SYSTEM && balances.get(from) < amount) {
            throw new LedgerException(HttpStatus.UNPROCESSABLE_ENTITY, "insufficient funds");
        }

        // 4. Double entry: one debit and one credit, plus the event, in the same transaction.
        //    One statement instead of five: each round trip holds a pooled connection and costs CPU on both sides.
        db.update("""
                WITH debit AS (UPDATE accounts SET balance = balance - ? WHERE id = ? RETURNING id, balance),
                     credit AS (UPDATE accounts SET balance = balance + ? WHERE id = ? RETURNING id, balance),
                     entries AS (INSERT INTO ledger_entries (transfer_id, account_id, amount, balance_after)
                                 SELECT ?, id, -?::bigint, balance FROM debit
                                 UNION ALL SELECT ?, id, ?::bigint, balance FROM credit)
                INSERT INTO outbox (transfer_id, payload) VALUES (?, ?)""",
                amount, from, amount, to, id, amount, id, amount, id,
                "{\"transferId\":\"%s\",\"from\":%d,\"to\":%d,\"amount\":%d}".formatted(id, from, to, amount));
        return new Transfer(id, from, to, amount);
    }

    private Transfer replay(String key, long from, long to, long amount) {
        Transfer original = db.queryForObject(
                "SELECT id, from_account, to_account, amount FROM transfers WHERE idempotency_key = ?",
                (rs, n) -> new Transfer(rs.getObject("id", UUID.class), rs.getLong("from_account"),
                        rs.getLong("to_account"), rs.getLong("amount")), key);
        if (original.from() != from || original.to() != to || original.amount() != amount) {
            throw new LedgerException(HttpStatus.CONFLICT, "idempotency key reused with a different request");
        }
        return original;
    }

    public Account account(long id) {
        return db.query("SELECT id, owner, balance FROM accounts WHERE id = ?",
                        (rs, n) -> new Account(rs.getLong("id"), rs.getString("owner"), rs.getLong("balance")), id)
                .stream().findFirst()
                .orElseThrow(() -> new LedgerException(HttpStatus.NOT_FOUND, "account not found"));
    }

    /** Keyset pagination: pass the last entry id seen as `before`. */
    public List<Entry> statement(long account, long before, int limit) {
        return db.query("SELECT id, transfer_id, amount, balance_after FROM ledger_entries "
                        + "WHERE account_id = ? AND id < ? ORDER BY id DESC LIMIT ?",
                (rs, n) -> new Entry(rs.getLong("id"), rs.getObject("transfer_id", UUID.class),
                        rs.getLong("amount"), rs.getLong("balance_after")),
                account, before, Math.clamp(limit, 1, 100));
    }
}
