-- Minimal outbox table for the ceiling model (PROBLEM.md section 6): what
-- PostgreSQL itself can do for append + head read + delete, without outboxpg.
DROP TABLE IF EXISTS bench_ob;
CREATE TABLE bench_ob (
  seq     bigserial PRIMARY KEY,
  key     text  NOT NULL,
  payload bytea NOT NULL
);
