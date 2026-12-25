# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Cold-start snapshot bootstrap in `deliver(..., cold_snapshot_threshold=...)`: when a peer is still at cursor zero and the bounded probe finds enough sendable history, the sender emits one validated signed snapshot frame instead of opening with multi-batch op-log replay. The producer cursor remains ack-gated exactly as in compaction-floor recovery; unsupported or unavailable snapshot builders log a warning and fall back to normal op replay. `cold_snapshot_threshold=None` keeps legacy delivery unchanged.
- Snapshot + compaction-floor transport (klanker#344), adopting `agents-wire>=0.2.0`: `build_snapshot_frame` wraps a store's signed `snapshot-ed25519/1` export in plane-bound `ws:snapshot`/`user:snapshot` frames, and `apply_snapshot_frame` validates shape, installs fail-closed through the store, then advances the receiver peer cursor to the signed `head_ord` so incremental op delivery resumes cleanly after the baseline. `deliver(..., snapshot_builder=...)` serves a validated snapshot when a structured `ResyncRequired`-style cursor/floor gap blocks the tail, without optimistically advancing the producer cursor.
- Optional end-to-end op-log encryption lane (klanker#250): `agents_sync.e2e` wraps `agents-wire` plane-key generation, per-recipient Ed25519→X25519 key wrapping, and ordinal/plane/signer/key-generation-bound AEAD op encryption. `seal_op_frame` leaves only routing metadata and ciphertext clear; `unseal_op_frame` restores plaintext fail-closed (`missing_e2e_key`, wrong key, or AAD tampering). `deliver(..., seal_op=...)` encrypts frames before fan-out and `receive(..., unseal_op=..., require_e2e=True)` decrypts before normal strict validation/signature verification while loudly refusing plaintext downgrade frames as `unencrypted_e2e_plane`; plaintext frames remain backwards-compatible when E2E is not enabled.
- D3 op-frame signing (adopting `agents-wire`, dependency floor `agents-wire>=0.2.0,<1`): `pack_ops`/`deliver` accept `sign_envelope`/`scope` — unsigned local ops are signed via the callback, while ops already carrying `origin_signer`/`origin_sig` keep the original author's `auth` verbatim (a re-broadcasting hub NEVER re-signs a remote author's op). `receive`/`receive_events` accept `verify_envelope`/`scope`: a false answer or raised exception refuses the frame without calling ingest and without marking it seen, so redelivery after key-trust changes still heals. Signed frames forward `origin_signer`/`origin_sig` to ingest when the callback accepts them (legacy 6-arg stubs keep working untouched).
- Op-log authentication and per-plane E2E custody are now available inside `agents-sync` without any upward `klanker`/`agents-relay` dependency: `agents_sync.oplog_auth` provides Ed25519 frame signing/verification, strict unsigned-downgrade refusal, actor-spoof and trusted-signer gates, ord-scoped signer revocation, fleet/user key directory helpers, and privileged-write authorization with auditable refusal rows. Device registry access is dependency-inverted through `set_device_registry_loader` (with compatible host-local `devices.json` reads as the default). `agents_sync.e2e_plane` manages host-only plane keys, keywrap acceptance, rotation, and fail-closed frame seal/unseal wiring over the existing `agents_sync.e2e` cryptographic lane.

### Changed
- `receive`/`receive_events` validate every frame strictly against the canonical `agents-wire` v1/v2 contract instead of hand-rolled field checks: unknown keys, bool-coerced `added`, malformed `auth` and non-canonical HLC shapes are refused per frame. Event rows keep their independent per-row refusal semantics — one malformed row never blackholes valid siblings in the same envelope; only a broken envelope shape refuses wholesale.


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
