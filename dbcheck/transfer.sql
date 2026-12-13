CREATE OR REPLACE FUNCTION do_transfer(k TEXT, f BIGINT, t BIGINT, amt BIGINT) RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE bal BIGINT; tid UUID := gen_random_uuid(); n INT; after_ BIGINT;
BEGIN
  PERFORM id FROM accounts WHERE id IN (f, t) ORDER BY id FOR NO KEY UPDATE;
  INSERT INTO transfers (id, idempotency_key, from_account, to_account, amount)
    VALUES (tid, k, f, t, amt) ON CONFLICT (idempotency_key) DO NOTHING;
  GET DIAGNOSTICS n = ROW_COUNT;
  IF n = 0 THEN RETURN 'replay'; END IF;
  SELECT balance INTO bal FROM accounts WHERE id = f;
  IF bal < amt THEN DELETE FROM transfers WHERE id = tid; RETURN 'insufficient'; END IF;
  UPDATE accounts SET balance = balance - amt WHERE id = f RETURNING balance INTO after_;
  INSERT INTO ledger_entries (transfer_id, account_id, amount, balance_after) VALUES (tid, f, -amt, after_);
  UPDATE accounts SET balance = balance + amt WHERE id = t RETURNING balance INTO after_;
  INSERT INTO ledger_entries (transfer_id, account_id, amount, balance_after) VALUES (tid, t, amt, after_);
  RETURN 'ok';
END $$;
INSERT INTO accounts (id, owner, balance) SELECT g, 'u', 500 FROM generate_series(1, 10) g;
UPDATE accounts SET balance = -5000 WHERE id = 0;
