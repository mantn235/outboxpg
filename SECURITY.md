# Security policy

## Supported versions

Before v1.0.0, only the latest minor release receives fixes.

| Component | Supported |
|---|---|
| outboxpg | latest `v0.x` minor release |
| Go | 1.27 and newer (the module needs the standard library `uuid` package) |
| PostgreSQL | 15, 16, 17, 18, 19 |

## Reporting a vulnerability

Please do **not** open a public issue. Use GitHub's private vulnerability reporting on this repository (**Security → Report a vulnerability**) and include:

- the affected version or commit, Go version and PostgreSQL version;
- a minimal reproduction, ideally a Go test;
- the impact as you understand it.

This is a volunteer-maintained project: reports are handled on a best-effort basis, with an aim to acknowledge within 7 days. Confirmed issues are fixed in a patch release, with a GitHub security advisory.

## Scope

In scope, for example:

- a message delivered that the producing transaction rolled back;
- a committed message lost without `Discard`;
- per-key order broken while the documented assumptions hold;
- SQL injection through configuration or message fields;
- a fenced ex-leader changing rows;
- unbounded memory from input that the limits should reject.

Out of scope: the known limitations in the README, such as a leader frozen for longer than its lease, and duplicates, which at-least-once delivery allows.

## Design notes relevant to security

- **SQL.** All SQL is static, apart from one statement of the schema version 2 migration, which revokes `INSERT` on `messages` from roles read from the catalog, quoted with `quote_ident`. The schema name is checked against `^[a-z_][a-z0-9_]{0,62}$` and quoted. Every message field is a bind parameter.
- **Logs and events.** Payloads and headers are never logged or put in events. Stored error text goes through `RelayConfig.ErrorText`, so credentials in broker errors can be redacted. It is also cut to 2 KiB.
- **Privileges.** No superuser and no extensions are needed. `Migrate` needs `CREATE` on the database, or an existing schema it owns. The schema owner must not be a superuser: `enqueue()` is a `SECURITY DEFINER` function that runs as the owner, with a pinned `search_path` and no dynamic SQL, and `EXECUTE` on it is not left to `PUBLIC`. Producers are trusted callers: `enqueue()` takes the lock keys the library computes, so a producer role that calls it by hand with wrong keys can still break order for its own keys. It cannot skip the lock by inserting directly. At runtime the producer needs only `EXECUTE` on `enqueue()`, and the relay only DML on the outbox tables; `GrantSQL` returns the exact GRANTs, and `TestLeastPrivilegeRoles` checks them.
