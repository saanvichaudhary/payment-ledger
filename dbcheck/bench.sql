\set f random(1, 10)
\set t 1 + (:f + random(0, 8)) % 10
\set amt random(1, 400)
\set k random(1, 3000)
SELECT do_transfer('k' || :k, :f, :t, :amt);
