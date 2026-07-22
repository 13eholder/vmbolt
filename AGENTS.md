# Repository Guidelines

## Project Structure & Module Organization

This repository is the Go module `github.com/13eholder/vmbolt`, a pure-memory key/value store derived from bbolt. Core package files live at the repository root (`db.go`, `tx.go`, `bucket.go`, `cursor.go`, `node.go`, `snapshot.go`). Black-box tests live under `tests/` as `package vmbolt_test`; white-box tests that need unexported symbols remain at the repository root as `package vmbolt`. Shared internal helpers live under `internal/`, exported error aliases are in `errors/`, and version metadata is in `version/`. Utility scripts are in `scripts/`.

## Build, Test, and Development Commands

- `go test ./...`: run the full test suite.
- `make test`: run verbose tests with the Makefile timeout and optional flags.
- `ENABLE_RACE=true make test`: run tests with the race detector.
- `make coverage`: write atomic coverage data to `cover.out`.
- `make fmt`: verify `gofmt -s` and `goimports` output without modifying files.
- `./scripts/fix.sh`: apply `goimports`, `go fmt`, and `go mod tidy`.
- `make lint`: run `golangci-lint` using the Go version pinned in `.go-version`.
- `go test -bench . ./...`: run local benchmarks; use focused patterns such as `go test -bench BenchmarkCommitScaling -run '^$'`.

## Coding Style & Naming Conventions

Use standard Go formatting: tabs for indentation, `gofmt -s`, and `goimports` with local prefix `github.com/13eholder/vmbolt`. Keep package APIs close to bbolt naming where compatibility is intentional (`DB`, `Tx`, `Bucket`, `Cursor`). Tests follow Go names like `TestBucket_Put_Large` or `BenchmarkCommitScaling`; prefer descriptive suffixes for behavior and edge cases.

## Testing Guidelines

Add or update black-box tests under `tests/`; keep white-box tests at the repository root only when they need unexported symbols. Use `testify/require` for setup and fatal assertions, and `assert` where continuing is useful. For transaction, MVCC, snapshot, B+tree split/delete, or concurrency changes, run at least `go test ./...`; run `ENABLE_RACE=true make test` for concurrent reader/writer paths. Add benchmarks when changing commit, memory retention, or cursor performance.

## Commit & Pull Request Guidelines

Recent history uses concise conventional prefixes such as `fix:`, `perf:`, `test:`, and `refactor(phase2):`. Keep commits scoped and imperative, for example `fix: avoid node reference retention`. Pull requests should describe the behavior change, note any API or compatibility impact, link related issues, and include the exact tests or benchmarks run.

## Architecture Notes

The database is in-memory and volatile by default. Writes use a single-writer model with path-copy COW B+trees and publish one consistent `dbState` per commit. Preserve snapshot determinism and read transaction isolation when touching bucket, cursor, node, or transaction code.
