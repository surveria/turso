# Turso Agent Guidelines

SQLite rewrite in Rust. 40+ crate workspace.

## Quick Reference

```bash
cargo build                    # build. never build with --release
cargo test                     # rust unit/integration tests
cargo fmt                      # format (required)
cargo clippy --workspace --all-features --all-targets -- --deny=warnings  # lint
cargo run -q --bin tursodb -- -q # run the interactive cli. never run with --release

make test                      # TCL compat + sqlite3 + extensions + MVCC
make test-single TEST=foo.test # single TCL test
make -C sqlite/conformance run-rust ARGS='--snapshot-filter __never__'  # sqltest runner (preferred for new tests)
CI=1 make -C sqlite/conformance run-rust  # use only if snapshot tests are required

scripts/diff.sh "SQL" [label]  # compare sqlite3 vs tursodb output
```

## Testing

### Running Tests

- `cargo test` - Rust unit and integration tests
- `make test` - broad compatibility suite (TCL, sqlite3, extensions, MVCC)
- `make test-single TEST=foo.test` - single legacy TCL test
- `make -C sqlite/conformance run-rust ARGS='--snapshot-filter __never__'` - preferred `.sqltest` runner for new coverage
- `CI=1 make -C sqlite/conformance run-rust` - only when snapshot tests are required

### Test Organization

Default: add coverage to the narrowest existing test harness that can express the bug. Prefer extending an existing test file or directory over creating a new one.

- `sqlite/conformance/sqlite-sqltests/` - preferred for SQL conformance coverage. These tests run the same scenario against both Turso and SQLite, so use them first for parser, planner, executor, and SQL semantics work that fits the `.sqltest` DSL.
- `tests/integration/` - primary fallback when the behavior cannot be expressed cleanly in `.sqltest`. Put API-level regressions, multi-connection orchestration, storage assertions, injected failures, timeout behavior, and other Rust-driven scenarios here.
- `sqlite/conformance/upstream/` - imported upstream SQLite golden tests. Do not modify these for Turso behavior changes; use them as fixed compatibility coverage, and only touch them for intentional upstream sync or harness maintenance.
- `postgres/conformance/pg-sqltests/` - `.sqltest` coverage for the PostgreSQL frontend, run via `make -C postgres/conformance run` (spawns a tursopg server per test and drives it over the wire protocol). Only assert behavior real PostgreSQL also exhibits, so the corpus stays valid for differential runs.
- `testing/cli_tests/` - CLI-focused Python coverage for shell behavior and end-to-end command workflows.
- `tests/fuzz/` - minimized fuzz regressions and targeted edge cases that are easier to keep as Rust tests.
- `testing/simulator/` and `testing/concurrent-simulator/` - deterministic concurrency, scheduling, and failure-injection coverage for state-machine and I/O correctness.
- `testing/differential-oracle/` and `testing/stress/` - differential and long-running stress tooling. Use these for deeper investigation or specialized validation, not as the first stop for a focused regression test.

## Structure

```
limbo/
├── core/           # Database engine (translate/, storage/, vdbe/, io/, mvcc/)
├── sqlite/
│   └── parser/     # SQL parser (lexer, AST, grammar)
├── cli/            # tursodb CLI (REPL, MCP server, sync server)
├── bindings/       # Python, JS, Java, .NET, Go, Rust
├── extensions/     # crypto, regexp, csv, fuzzy, ipaddr, percentile
├── testing/        # simulator/, concurrent-simulator/, differential-oracle/
├── sync/           # engine/, sdk-kit/ (Turso Cloud sync)
├── sdk-kit/        # High-level SDK abstraction
└── tools/          # dbhash utility
```

## Where to Look

| Task | Location | Notes |
|------|----------|-------|
| Query execution | `core/vdbe/execute.rs` | 12k LOC bytecode interpreter |
| SQL compilation | `core/translate/` | AST → bytecode, optimizer in `optimizer/` |
| B-tree/pages | `core/storage/btree.rs` | 10k LOC, SQLite-compatible format |
| WAL/durability | `core/storage/wal.rs` | Write-ahead log, checkpointing |
| SQL parsing | `sqlite/parser/src/parser.rs` | 11k LOC recursive descent |
| Add extension | `extensions/core/` | ExtensionApi, scalar/aggregate/vtab traits |
| Add binding | `bindings/` | PyO3, NAPI, JNI, FRB, CGO patterns |
| Deterministic tests | `testing/simulator/` | Fault injection, differential testing |
| New SQL tests | `sqlite/conformance/sqlite-sqltests/` | `.sqltest` format preferred |
| Quick sqlite3 diff | `scripts/diff.sh` | Compare sqlite3 vs tursodb output for a query |
| MVCC testing REPL | `cli/mvcc_repl.rs` | Multi-conn concurrent txn testing REPL        |

## Guides

- **[Testing](docs/agent-guides/testing.md)** - test types, when to use, how to write
- **[Code Quality](docs/agent-guides/code-quality.md)** - correctness rules, Rust patterns, comments
- **[Debugging](docs/agent-guides/debugging.md)** - bytecode comparison, logging, sanitizers
- **[PR Workflow](docs/agent-guides/pr-workflow.md)** - commits, CI, dependencies
- **[Transaction Correctness](docs/agent-guides/transaction-correctness.md)** - WAL, checkpointing, concurrency
- **[Storage Format](docs/agent-guides/storage-format.md)** - file format, B-trees, pages
- **[Async I/O Model](docs/agent-guides/async-io-model.md)** - IOResult, state machines, re-entrancy
- **[MVCC](docs/agent-guides/mvcc.md)** - experimental multi-version concurrency (WIP)

## Shared Development Workflow

### Language And Repository Safety

- Write code comments, runtime logs, and documentation in English.
- Never commit secrets, credentials, private keys, personal data, or generated
  reports that are not intentional repository artifacts.
- Handle returned errors and add enough context to make failures actionable.
  Do not silently discard failed operations.
- Before adding a third-party dependency, check its license and update the
  repository's attribution or notice files when required.
- When integrating with an external API, verify names, parameters, and behavior
  against its current primary documentation instead of guessing.

### Tasks, Branches, And Worktrees

- Use the shared local `.agent-tasks` directory as an untracked coordination
  index for new tasks. Resolve it from any linked worktree with
  `task_dir="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/.agent-tasks"`.
- Before claiming new work, inspect only the filenames of the 40 most recently
  modified task records. Open a record only when its filename suggests an
  overlap or its details are needed for an explicit handoff.
- Name records
  `[status]__YYYYMMDDTHHMMSSZ__area__task-slug__agent-id__task-id.md`. Include
  compact metadata for the owner, objective, branch, worktree, pull request,
  progress, blockers, and remaining work; never copy secrets or transcripts.
- Treat `[claimed]`, `[in-progress]`, `[blocked]`, and `[ready]` records as
  exclusive reservations. Never take over one silently, even if it looks stale.
  Resume it only when the current conversation created it or its owner explicitly
  hands it off.
- Use `[claimed]` during setup, `[in-progress]` while changing the repository,
  `[blocked]` only for a concrete blocker, `[ready]` while integration is
  pending, `[done]` after merge and cleanup, and `[cancelled]` when work ends
  without integration. Rename the record and update its contents together.
- Give every new task a session-unique owner token, a separate branch based on a
  freshly fetched `origin/main`, and a separate worktree. Keep the task record
  current at meaningful checkpoints and leave terminal records as local history.
- Open a draft pull request early when GitHub is available. Push coherent,
  descriptive checkpoints so important progress is recoverable; avoid vague
  commit subjects such as `WIP` or `more fixes`.
- Keep the pull request in draft while implementation is incomplete. Preserve
  task branches after completion unless the user explicitly asks to delete one,
  and remove the completed task worktree after integration.
- A task already active before these rules were adopted may continue in its
  explicitly handed-off branch and worktree. Apply the isolation rules to every
  new task.

### Pull Requests And Merge

- Route every change to `main` through a pull request. Do not push feature work
  directly to `main`.
- Keep commits focused and reviewable. Follow the repository's commit-message
  convention, explain intent and non-obvious tradeoffs, and sign every pull
  request commit with a GitHub-verified key and author/committer email.
- A pull request description must state what changed, why, noteworthy decisions
  or problems, validation performed, and any remaining work or known limits.
- Mark a pull request ready only when implementation and proportional local
  validation are complete. Report every planned check as passed, failed, or
  skipped with a concrete reason.
- Merge only the exact final head that passed all required CI checks. Prefer the
  merge queue when the repository provides one.
- If no merge queue is available, fetch the latest `origin/main`, refresh the
  branch onto that exact base, push it, wait for fresh required checks, and
  confirm that `origin/main` has not moved before merging.
- Use a squash merge with a descriptive subject and body. Do not bypass branch
  protection or required checks.
- After merge, fast-forward the local `main` to `origin/main`, confirm their
  commit IDs match, and confirm the working tree is clean.

## Commit Messages

Use an optional component scope followed by a lowercase imperative summary with
no trailing period:

```text
[scope: ]<imperative summary>

<why the change is needed and what invariant or bug it addresses>

<non-obvious implementation details or tradeoffs, if needed>

Tests: <relevant validation, if useful>

Fixes #1234
```

For example: `core/mvcc: preserve B-tree cleanup markers in commit logs`.
Explain intent rather than narrating the diff. Omit the body only when the
subject fully explains a trivial change. Conventional Commit prefixes such as
`feat(scope):` are not required. See [CONTRIBUTING.md](CONTRIBUTING.md) for a
complete example.

## Benchmark Naming

- Criterion benchmark functions must use `#[turso_macros::codspeed_criterion_benchmark]` so stable and nightly CodSpeed runs get distinct benchmark names.
- Divan benchmark functions must use `#[turso_macros::divan_bench]` for the same stable/nightly naming behavior.

## Core Principles

1. **Correctness paramount.** Production DB, not a toy. Crash > corrupt
2. **SQLite compatibility.** Compare bytecode with `EXPLAIN`
3. **Every change needs a test.** Must fail without change, pass with it
4. **Assert invariants.** Don't silently fail. Don't hedge with if-statements
5. **Own your regressions.** If tests fail after your change, they are your regressions. Debug them directly. Never stash/revert to "check if they fail on main" — that wastes time and is categorically banned.
6. **Validate your hypotheses.**: If you suspect a given cause for a bug, validate it and provide incontrovertible evidence. NEVER make unearned assumptions.

## Always use plain language instead of complex jargon

OOGA BOOGA! Programming already complex! Use simple word! Say what you mean! Examples:

```diff
-    /// Number of generated statements outside the engines' shared executable domain.
+    /// Number of statements skipped because EXPLAIN failed in at least one engine.

...

-    fn empty_schema_only_selects_bootstrap_safe_statements() {
+    fn empty_schema_never_chooses_a_statement_that_needs_a_table() {
```

No-one knows what the hell a bootstrap-safe statement is. Everyone knows what "a statement that needs a table" is.

## CI Note

Running in GitHub Action? Max-turns limit in `.github/workflows/claude.yml`. OK to push WIP and continue in another action. Stay focused, avoid rabbit holes.
