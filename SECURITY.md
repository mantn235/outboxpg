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
- **Privileges.** No superuser and no extensions are needed. `Migrate` needs `CREATE` on the database, or an existing schema it owns. The schema owner must not be a superuser: `enqueue()` is a `SECURITY DEFINER` function that runs as the owner, with a pinned `search_path` and no dynamic SQL, and `EXECUTE` on it is not left to `PUBLIC`. Producers are trusted callers: `enqueue()` takes the lock keys the library computes, so a producer role that calls it by hand with wrong keys can still break order for its own keys. It cannot skip the lock by inserting directly, as long as no other role holds `INSERT` on `messages` (see below). At runtime the producer needs only `EXECUTE` on `enqueue()`, and the relay only DML on the outbox tables; `GrantSQL` returns the exact GRANTs, and `TestLeastPrivilegeRoles` checks them.
- **Two rules `Migrate` does not enforce.** `Outbox.CheckPrivileges` checks both, and that no role other than a superuser is a member of the owner, and that `PUBLIC` may not execute `enqueue()`. It returns an error wrapping `ErrUnsafePrivileges` that lists every finding; any role can run it. Run it from a deployment check after `Migrate` and `GrantSQL`.
  - *The owner is not a superuser.* `Migrate` does not check it: test and development databases often run as a superuser, and with a static function body refusing them would add little. Use an owner that is not a superuser in production; a trigger or other code someone later adds on `messages` would otherwise run with superuser rights inside `enqueue()`.
  - *No other role can insert into `messages`.* The schema version 2 migration revokes the table-level `INSERT` grants that exist when it runs. It does not revoke column-level grants (`GRANT INSERT (col, ...)`), and it cannot prevent grants made later; either lets that role insert directly and skip the per-key lock (verified on PostgreSQL 18.7, 2026-12-18). This query lists every role other than the owner that can insert, table-level or column-level; it should return no rows:

    ```sql
    SELECT DISTINCT CASE x.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END AS role
    FROM (SELECT c.relacl AS acl, c.relowner AS owner
            FROM pg_class c WHERE c.oid = 'outboxpg.messages'::regclass
          UNION ALL
          SELECT a.attacl, c.relowner
            FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
           WHERE a.attrelid = 'outboxpg.messages'::regclass AND a.attacl IS NOT NULL) s,
         aclexplode(s.acl) x
    WHERE x.privilege_type = 'INSERT' AND x.grantee <> s.owner;
    ```

    Replace `outboxpg` with your `Config.Schema`. Members of the owner role, and superusers, can always insert. `CheckPrivileges` runs this query and the other checks for you.
