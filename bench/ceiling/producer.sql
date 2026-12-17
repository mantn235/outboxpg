-- One message per transaction under a per-key advisory lock, 256-byte payload,
-- 10,000 keys. Run with pgbench -n -M prepared -f producer.sql.
\set k random(1, 10000)
BEGIN;
SELECT pg_advisory_xact_lock(1, :k);
INSERT INTO bench_ob (key, payload) VALUES (:k::text, decode(repeat('ab', 256), 'hex'));
COMMIT;
