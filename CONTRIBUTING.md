# Contributing

Thank you for helping. Issues and pull requests are welcome. For anything larger than a small fix, please open an issue first so we can agree on the approach. The design has invariants ([docs/DESIGN.md](docs/DESIGN.md) §2) that a change must keep.

## Development

You need Go 1.27 or newer and PostgreSQL 15 or newer (`initdb` and `pg_ctl` on `PATH` for the throwaway cluster).

```sh
eval "$(scripts/testdb.sh start)"   # sets OUTBOXPG_TEST_DSN
go test -race ./...                 # unit, integration and model-based tests
scripts/testdb.sh stop

golangci-lint run ./...             # v2; configuration in .golangci.yml
govulncheck ./...
```

Without `OUTBOXPG_TEST_DSN` the integration tests skip; CI sets `OUTBOXPG_TEST_REQUIRE_DB=1` so they cannot skip there. To run them through a pooler in transaction mode, as the `test-pgbouncer` job does, also set `OUTBOXPG_TEST_POOLER=transaction`: the tests that switch roles with `SET ROLE` then skip, because the pooler would hand that session to other clients. The ordering tests run for 3 s by default; set `OUTBOXPG_ORDER_SECONDS=30` for a longer soak.

## What a change needs

- **Tests that fail without the change.** For a bug: a test that reproduces it. For behaviour that affects order or delivery: a case in the model-based tests (`order_test.go`), and confidence that the negative control still fails.
- **No new dependencies** unless they are essential. The module depends only on pgx.
- **Documentation:** doc comments on exported identifiers (the linter checks), and the README or DESIGN when behaviour changes. A line under `Unreleased` in [CHANGELOG.md](CHANGELOG.md).
- **Schema changes** are a new migration version, never an edit of a released one. `TestReleasedMigrationsUnchanged` pins the SHA-256 of each released migration; when you release a new version, add its hash there.
- **Commits** follow [Conventional Commits](https://www.conventionalcommits.org/) (`fix(relay): …`, `feat: …`); keep pull requests to one concern.

## Releases

Maintainers release from `main`:

1. Move the `Unreleased` entries in CHANGELOG.md under a new version heading with the date.
2. Tag the commit with an annotated tag, `git tag -a vX.Y.Z -m vX.Y.Z`, and push the tag.
3. Create a GitHub release from the tag with the CHANGELOG section as its notes.

Versions follow [Semantic Versioning](https://semver.org/). Before v1.0.0, a minor version may break the API. A tag is never moved or deleted once pushed: the go command checks each module version against the hash recorded when it was first downloaded (in go.sum and the checksum database), so a moved tag fails verification for users (`go help module-auth`).

## Performance claims

Numbers in documentation must come from a run of [bench/](bench/), with the environment stated. See [bench/README.md](bench/README.md).
