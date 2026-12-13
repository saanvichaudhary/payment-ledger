set -e
B=/usr/lib/postgresql/16/bin
D=$(mktemp -d); cp "$(dirname "$0")"/*.sql ../src/main/resources/schema.sql "$D"/ 2>/dev/null || cp "$(dirname "$0")"/*.sql "$(dirname "$0")"/../src/main/resources/schema.sql "$D"/
chown -R postgres "$D"; cd "$D"
run() { su postgres -c "$*"; }
run "$B/initdb -D $D/db -A trust" >/dev/null
run "$B/pg_ctl -D $D/db -o '-p 5499 -k $D' -l $D/log start" >/dev/null
trap 'run "$B/pg_ctl -D $D/db stop" >/dev/null' EXIT
Q="psql -h $D -p 5499 -v ON_ERROR_STOP=1 -qAt postgres"
run "$Q -f schema.sql -f transfer.sql"
run "$B/pgbench -h $D -p 5499 -n -c 32 -j 2 -t 500 -f bench.sql postgres" 2>&1 | grep -E 'processed|failed|tps|ERROR'
echo "sum of balances: $(run "$Q -c 'SELECT sum(balance) FROM accounts'")"
echo "negative user accounts: $(run "$Q -c 'SELECT count(*) FROM accounts WHERE id<>0 AND balance<0'")"
echo "transfers: $(run "$Q -c 'SELECT count(*) FROM transfers'"), unbalanced: $(run "$Q -c 'SELECT count(*) FROM (SELECT transfer_id FROM ledger_entries GROUP BY 1 HAVING sum(amount)<>0 OR count(*)<>2) x'")"
grep -c 'deadlock detected' log || true
