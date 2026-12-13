# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- D3 op-frame signing (adopting `agents-oplog-spec`, new dependency `agents-oplog-spec>=0.1.0,<1`): `pack_ops`/`deliver` accept `sign_envelope`/`scope` — unsigned local ops are signed via the callback, while ops already carrying `origin_signer`/`origin_sig` keep the original author's `auth` verbatim (a re-broadcasting hub NEVER re-signs a remote author's op). `receive`/`receive_events` accept `verify_envelope`/`scope`: a false answer or raised exception refuses the frame without calling ingest and without marking it seen, so redelivery after key-trust changes still heals. Signed frames forward `origin_signer`/`origin_sig` to ingest when the callback accepts them (legacy 6-arg stubs keep working untouched).

### Changed
- `receive`/`receive_events` validate every frame strictly against the canonical `agents-oplog-spec` v1/v2 contract instead of hand-rolled field checks: unknown keys, bool-coerced `added`, malformed `auth` and non-canonical HLC shapes are refused per frame. Event rows keep their independent per-row refusal semantics — one malformed row never blackholes valid siblings in the same envelope; only a broken envelope shape refuses wholesale.


### Added
- `personas`, `schedules`, `config` sync domains; SQLite sidecar exclusions (`.db`/`.sqlite`/`.sqlite3`/`-wal`/`-shm`) so live stores never sync half-written state (#5).

### Changed
- `.mailmap` maps legacy `Klix`/`Felix Kempf` author names to `Klix927` (no history rewrite; display only).

### Changed
- README describes workspace-domain sync (Host > Workspace, `<host>/keys`); no `~/.agents` ecosystem wording outside migration notes.

### Changed
- Workspace resolves via `agents-workspace` (`AGENTS_WORKSPACE`); `AGENTS_DIR` removed (breaking).
- Syncable domains are workspace domains only: `memory`, `skills`, `rules`, `traces`. `docs`, `identity`, `known_dids` dropped (host-only or gone).
- `sync_config.json` stays at workspace level; env `AGENTS_SYNC_CONFIG_FILE` (`AGENTS_SYNC_CONFIG` deprecated alias).
- `node_id` and `host_base_root` move to `<host>/agents.json`; personal host-path default removed, `require_host_base_root()` errors clearly when unset.
- CLI label `Agents Home` -> `Workspace`.

## [0.1.0] - 2026-10-21

### Added
- Unified multi-device cloud synchronization engine across `~/.agents` sub-domains (`memory`, `skills`, `docs`, `rules`, `identity`, `traces`, `known_dids`).
- Decoupled stack-wide sync from `agents-memory`, providing a dedicated CLI and client/server protocol for local and cloud environments.
- Pure standard-library HTTP client (`urllib.request`) with zero external runtime dependencies.
- FastAPI cloud vault server (`agents-sync[server]`) with Dockerfile for deployment on Coolify and VPS.
- Chronological JSONL event stream merging with timestamp-based deduplication for multi-node and multi-user traces.
- 3-way markdown bullet and section merge with tombstone tracking (`.tombstones.json`) to prevent resurrection of deleted items.
- Deterministic multi-user identity merging for `identity.json`.
- Strict host key isolation preventing Ed25519 private keys (`*.ed25519`) from ever leaving the host.

### Security
- Bearer token passed strictly via environment variable (`AGENTS_SYNC_TOKEN`) or persistent config file rather than command-line argument flags, preventing token leakage in process tables.
