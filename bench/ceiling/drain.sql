-- The relay's database work for one pass of 1,000 rows: read from the head
-- and delete what was read. Run with pgbench -n -c 1 -f drain.sql.
WITH h AS (SELECT seq FROM bench_ob ORDER BY seq LIMIT 1000)
DELETE FROM bench_ob USING h WHERE bench_ob.seq = h.seq;
