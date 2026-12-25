"""Store op-log distribution: envelopes, peer cursors, dedupe, resume.

Ownership boundary: agents-sync delivers, agents-store decides. This
module is a store-agnostic carrier — it serializes ops pulled from a
store's ops_since() tail into wire envelopes, tracks per-peer send
cursors, and hands received envelopes to a caller-supplied ingest
callback. No agents-store import is required at the wire layer; the
receiving side owns semantics (ord, dedupe by origin, view resolution).

Envelope shape (one store tx on the wire):

    {
      "v":      1,                 # envelope format version
      "actor":  "<node_id>",       # origin node of the tx
      "seq":    <int>,             # origin-local tx id (dedupe key)
      "hlc":    "<ord key>",       # global ordering key
      "op":     "assert",          # store tx op kind
      "note":   <str|null>,
      "datoms": [{"e","a","v","added"}, ...]
    }

Dedupe identity is (actor, seq): a tx re-broadcast through any number of
hubs keeps its true origin, so echo and re-delivery collapse.

Typed first-party trace events use envelope v2 (`op="events"`). The
transport still dedupes on (actor, seq); event identity is `event_id`,
falling back to `natural_key`. Receivers fail closed on non-first-party
lineage and non-syncable `sync_scope`.
"""
from __future__ import annotations

import contextlib
import inspect
import json
import logging
import os
import tempfile
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Protocol, Tuple

from agents_wire.envelope import (
    ENVELOPE_VERSION,
    EVENTS_ENVELOPE_VERSION,
    validate_v1_envelope,
    validate_v2_envelope,
)
from agents_wire.errors import EnvelopeError, SnapshotError
from agents_wire.origin import is_local_origin, should_suppress_echo  # noqa: F401
from agents_wire.signing import attach_auth

from .e2e import (  # noqa: F401
    build_keywrap_bundle,
    extract_plane_key,
    is_sealed_op_frame,
    seal_op_frame,
    unseal_op_frame,
)
from .snapshot_sync import (  # noqa: F401
    apply_snapshot_frame,
    build_snapshot_frame,
    validate_snapshot_frame,
)

try:  # POSIX advisory locks
    import fcntl
except ImportError:  # Windows
    fcntl = None
try:  # Windows advisory locks
    import msvcrt
except ImportError:  # POSIX
    msvcrt = None

log = logging.getLogger(__name__)

PEERS_FILE = "sync_peers.json"


class IngestFn(Protocol):
    """Store-side ingest callback: (actor, seq, hlc, datoms, *, op, note)
    -> result carrying .applied/.dupes/.refused datom counts."""

    def __call__(
        self,
        actor: str,
        seq: int,
        hlc: str,
        datoms: Iterable[Tuple[str, str, str, bool]],
        *,
        op: str = "assert",
        note: str | None = None,
    ) -> Any: ...


class EventIngestFn(Protocol):
    """Trace-side ingest callback for one replicated first-party event.

    Return falsy to refuse the row; the receiver counts it and does not
    remember its dedupe key.
    """

    def __call__(self, event: Dict[str, Any]) -> Any: ...


def pack_ops(
    ops: List[Dict[str, Any]],
    node_id: str,
    *,
    sign_envelope: Callable[[Dict[str, Any], str], Any] | None = None,
    scope: str = "",
) -> List[Dict[str, Any]]:
    """Store ops_since rows -> wire envelopes.

    Locally-minted ops carry origin_actor=None; the sender stamps its own
    node_id so receivers dedupe on (sender, tx). Re-broadcast ops keep
    their true origin identity.

    Signing (oplog-sig-ed25519/1): an op that already carries non-empty
    ``origin_signer``/``origin_sig`` keeps its original author's ``auth``
    verbatim — a hub re-broadcast must NEVER re-sign a remote author's op.
    Otherwise, when ``sign_envelope`` is given it is consulted as
    ``sign_envelope(env, scope)``; a dict answer carrying ``signer``/``sig``
    is attached as the envelope's ``auth``.
    """
    out: List[Dict[str, Any]] = []
    for op in ops:
        env = {
            "v": ENVELOPE_VERSION,
            "actor": op.get("origin_actor") or node_id,
            "seq": (int(op["origin_seq"]) if op.get("origin_seq") is not None
                    else int(op["tx"])),
            "hlc": op.get("hlc") or "",
            "op": op.get("op") or "assert",
            "note": op.get("note"),
            "datoms": [dict(d) for d in op.get("datoms", [])],
        }
        origin_signer = op.get("origin_signer")
        origin_sig = op.get("origin_sig")
        if origin_signer and origin_sig:
            env = attach_auth(env, signer=origin_signer, sig=origin_sig)
        elif sign_envelope is not None:
            auth = sign_envelope(env, scope)
            if isinstance(auth, dict) and auth.get("signer") and auth.get("sig"):
                env = attach_auth(env, signer=auth["signer"], sig=auth["sig"])
        out.append(env)
    return out


def dedupe_key(env: Dict[str, Any]) -> str:
    return f"{env['actor']}:{env['seq']}"


def pack_events(
    events: List[Dict[str, Any]],
    node_id: str,
    *,
    seq: int,
    hlc: str = "",
    note: str | None = None,
) -> Dict[str, Any]:
    """Pack typed first-party trace events into one opdist v2 envelope.

    The caller owns the monotonic `seq` for this (node, stream). Event
    identity/dedupe is `event_id`, falling back to `natural_key`; the
    envelope `(actor, seq)` remains the transport redelivery key.
    """
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
        raise ValueError("event envelope seq must be a non-negative int")
    rows: List[Dict[str, Any]] = []
    for event in events or []:
        if not isinstance(event, dict):
            raise ValueError("trace events must be JSON objects")
        rows.append(dict(event))
    return {
        "v": EVENTS_ENVELOPE_VERSION,
        "actor": node_id,
        "seq": seq,
        "hlc": hlc,
        "op": "events",
        "note": note,
        "events": rows,
    }


def event_dedupe_key(event: Dict[str, Any]) -> str:
    event_id = str((event or {}).get("event_id") or "").strip()
    if event_id:
        return f"event:{event_id}"
    natural_key = str((event or {}).get("natural_key") or "").strip()
    if natural_key:
        return f"natural:{natural_key}"
    return ""


def receive_events(
    envelopes: List[Dict[str, Any]],
    ingest_event: EventIngestFn,
    seen: BoundedSeen | None = None,
    *,
    verify_envelope: Callable[[Dict[str, Any], str], Any] | None = None,
    scope: str = "",
) -> Dict[str, int]:
    """Receive typed first-party trace event envelopes.

    Frames are validated strictly against the canonical agents-wire
    v2 contract; malformed frames refuse individually without aborting the
    batch. ``verify_envelope(validated, scope)`` is the same
    signature/authorization gate as `receive`.

    Fail closed: only `origin_class="first_party"` rows with an explicit
    syncable `sync_scope` (`workspace` or `room`) are accepted. Replication
    marks `transport="replicated"` and never changes epistemic lineage.
    """
    stats = {
        "applied": 0,
        "dupes": 0,
        "refused": 0,
        "envelopes": 0,
        "events": 0,
    }
    for env in envelopes or []:
        # Event rows carry independent dedupe identities and lineage, so a
        # single malformed row must not blackhole its valid siblings:
        # envelope SHAPE is validated strictly (keys/actor/seq/hlc/op/note),
        # rows are then validated one by one under the exact validate_event
        # rules — a bad row refuses individually, never the whole frame.
        # Only a frame whose shape itself is broken refuses wholesale.
        try:
            validated = validate_v2_envelope(env)
        except EnvelopeError as exc:
            if not isinstance(env, dict):
                stats["refused"] += 1
                log.warning("opdist: refused invalid event envelope: %s", exc)
                continue
            try:
                shape = validate_v2_envelope({**env, "events": []})
            except EnvelopeError:
                stats["refused"] += 1
                log.warning("opdist: refused invalid event envelope: %s", exc)
                continue
            validated = {
                "v": EVENTS_ENVELOPE_VERSION,
                "actor": env["actor"],
                "seq": env["seq"],
                "hlc": env["hlc"],
                "op": "events",
                "note": env["note"],
                "events": list(env.get("events") or []),
            }
            if "auth" in shape:
                # a signed envelope with one bad sibling row must still
                # present its auth to verify_envelope — shape validation
                # already strict-validated the auth object itself
                validated["auth"] = shape["auth"]
        if verify_envelope is not None:
            try:
                allowed = verify_envelope(validated, scope)
            except Exception as exc:
                stats["refused"] += 1
                log.warning("opdist: event envelope verification error: %s", exc)
                continue
            if not allowed:
                stats["refused"] += 1
                log.warning("opdist: refused event envelope failing verification")
                continue
        events = validated["events"]
        env_key = dedupe_key(validated)
        if seen is not None and env_key in seen:
            stats["dupes"] += len(events)
            continue
        refused_here = 0
        applied_here = 0
        for raw in events:
            if not isinstance(raw, dict):
                refused_here += 1
                continue
            session = raw.get("session")
            event_type = raw.get("type")
            ts = raw.get("ts")
            sync_scope = raw.get("sync_scope")
            origin_class = raw.get("origin_class")
            metadata = raw.get("metadata")
            if (
                not isinstance(session, str) or not session.strip()
                or not isinstance(event_type, str) or not event_type.strip()
                or not isinstance(ts, str) or not ts.strip()
                or sync_scope not in ("workspace", "room")
                or origin_class != "first_party"
                or (metadata is not None and not isinstance(metadata, dict))
            ):
                refused_here += 1
                continue
            key = event_dedupe_key(raw)
            if not key:
                refused_here += 1
                continue
            if seen is not None and key in seen:
                stats["dupes"] += 1
                continue
            row = dict(raw)
            row["transport"] = "replicated"
            row["origin_class"] = "first_party"
            if ingest_event(row) is False:
                refused_here += 1
                continue
            applied_here += 1
            stats["events"] += 1
            if seen is not None:
                seen.add(key)
        stats["envelopes"] += 1
        stats["applied"] += applied_here
        stats["refused"] += refused_here
        # Only a fully accepted envelope is transport-deduped. A partial
        # refusal redelivers; already applied event keys dedupe locally.
        if seen is not None and refused_here == 0:
            seen.add(env_key)
    return stats


class BoundedSeen:
    """Fast-path dedupe ring: last N envelope keys in memory. The store's
    origin index remains the only durable truth — this is a pure
    short-circuit for hot redelivery loops."""

    def __init__(self, size: int = 4096):
        if size < 1:
            raise ValueError("BoundedSeen size must be >= 1")
        self._size = size
        self._keys: OrderedDict[str, None] = OrderedDict()

    def __contains__(self, key: str) -> bool:
        return key in self._keys

    def add(self, key: str) -> None:
        if key in self._keys:
            self._keys.move_to_end(key)
            return
        self._keys[key] = None
        while len(self._keys) > self._size:
            self._keys.popitem(last=False)


_BOOK_LOCKS: Dict[str, threading.RLock] = {}
_BOOK_LOCKS_GUARD = threading.Lock()


def _book_lock(path: Path) -> threading.RLock:
    """One lock per resolved peers-file path, shared by every PeerBook
    instance pointing at it (multiple hub workers can hold separate
    books on the same sync_peers.json)."""
    key = os.path.normcase(str(Path(path).resolve()))
    with _BOOK_LOCKS_GUARD:
        lock = _BOOK_LOCKS.get(key)
        if lock is None:
            lock = _BOOK_LOCKS[key] = threading.RLock()
        return lock


@contextlib.contextmanager
def _advisory_lock(lock_path: Path):
    """Cross-process advisory lock on a sidecar file.

    fcntl.flock on POSIX, msvcrt.locking on Windows; silently absent
    where neither exists (single-platform stdlib only). Never nest: the
    same process re-locking a region it already holds can block on
    itself, so only _load/_save/_reload acquire it, always under
    self._lock and always in that order.
    """
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "a+b") as f:
        if fcntl is not None:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        elif msvcrt is not None:
            f.seek(0, os.SEEK_END)
            if f.tell() == 0:  # locking needs a real byte at offset 0
                f.write(b"\0")
                f.flush()
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            yield


class PeerBook:
    """Per-peer send/receive cursors in a JSON sidecar file.

    acked = last origin-seq the peer confirmed — the single durable
    delivery cursor (the send floor deliver() consults). cursor = the
    legacy optimistic send position, kept for callers that report it —
    it NEVER feeds the send floor. resync resets the peer to 0.

    Mutations serialize on two locks: self._lock (per-path RLock, same
    process) and an advisory lockfile beside the peers file (across
    processes). Reads reload whenever the file's (mtime_ns, size)
    changed, so sibling writers never leave this instance stale.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = _book_lock(self.path)
        self._lock_path = self.path.with_name(self.path.name + ".lock")
        self._peers: Dict[str, Dict[str, Any]] = {}
        self._stamp: Tuple[int, int] | None = None
        self._load()

    def _stat(self) -> Tuple[int, int] | None:
        try:
            st = self.path.stat()
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _read(self) -> Dict[str, Dict[str, Any]]:
        if self.path.exists():
            try:
                data = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
            except (json.JSONDecodeError, OSError):
                pass
        return {}

    def _reload_if_stale(self) -> None:
        """Pick up disk writes from sibling instances/processes. Called
        with self._lock held; a missing file invalidates too."""
        if self._stat() != self._stamp:
            with _advisory_lock(self._lock_path):
                self._peers = self._read()
                self._stamp = self._stat()

    def _load(self) -> None:
        with self._lock:
            with _advisory_lock(self._lock_path):
                self._peers = self._read()
                self._stamp = self._stat()

    def _save(self, reset: Iterable[str] = ()) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        reset = frozenset(reset)
        # Reload-merge under BOTH locks BEFORE the replace: peers
        # written by sibling instances merge monotonically (max per
        # field) so one worker never clobbers another's cursors. Peers
        # in `reset` take the in-memory record verbatim (resync intent).
        with self._lock:
            with _advisory_lock(self._lock_path):
                disk = self._read()
                merged: Dict[str, Dict[str, Any]] = {}
                for peer in set(disk) | set(self._peers):
                    if peer in reset:
                        merged[peer] = dict(self._peers[peer])
                        continue
                    d = disk.get(peer) or {}
                    m = self._peers.get(peer) or {}
                    merged[peer] = {
                        "cursor": max(int(d.get("cursor", 0)),
                                      int(m.get("cursor", 0))),
                        "acked": max(int(d.get("acked", 0)),
                                     int(m.get("acked", 0))),
                    }
                fd, tmp = tempfile.mkstemp(dir=str(self.path.parent),
                                           suffix=".tmp")
                try:
                    with os.fdopen(fd, "w", encoding="utf-8") as f:
                        json.dump(merged, f, indent=1, sort_keys=True)
                    os.replace(tmp, self.path)
                except OSError:
                    try:
                        os.unlink(tmp)
                    except OSError:
                        pass
                    raise
                self._peers = merged
                self._stamp = self._stat()

    def cursor(self, peer: str) -> int:
        """Optimistic send cursor — reporting only, never the floor."""
        with self._lock:
            self._reload_if_stale()
            return int(self._peers.get(peer, {}).get("cursor", 0))

    def acked(self, peer: str) -> int:
        """Durable receive cursor the peer confirmed — the send floor."""
        with self._lock:
            self._reload_if_stale()
            return int(self._peers.get(peer, {}).get("acked", 0))

    def advance(self, peer: str, cursor: int) -> None:
        """Move the optimistic send cursor only. The acked floor is
        untouched: a send without ack must redeliver, so advance() must
        never let an optimistic position masquerade as confirmed."""
        with self._lock:
            self._reload_if_stale()
            rec = self._peers.setdefault(peer, {"cursor": 0, "acked": 0})
            rec["cursor"] = max(int(rec["cursor"]), int(cursor))
            self._save()

    def ack(self, peer: str, seq: int) -> None:
        with self._lock:
            self._reload_if_stale()
            rec = self._peers.setdefault(peer, {"cursor": 0, "acked": 0})
            rec["acked"] = max(int(rec["acked"]), int(seq))
            rec["cursor"] = max(int(rec["cursor"]), int(seq))
            self._save()

    def resync(self, peer: str) -> None:
        """Drop the peer cursor: next pull replays the full tail."""
        with self._lock:
            self._peers[peer] = {"cursor": 0, "acked": 0}
            self._save(reset={peer})


def _since_kwargs(
    ops_since: Callable[..., List[Dict[str, Any]]],
    origin_only: bool,
    exclude_origin: str | None,
    local_origins: Tuple[str, ...],
    exclude_origin_prefixes: Tuple[str, ...],
) -> Dict[str, Any]:
    """Filter kwargs the ops_since callable accepts. Forwarded filters
    let the store reject ops at SQL level; the in-memory check in
    deliver() stays authoritative either way (idempotent)."""
    try:
        params = inspect.signature(ops_since).parameters
    except (TypeError, ValueError):
        params = {}
    accepts_all = any(p.kind is inspect.Parameter.VAR_KEYWORD
                      for p in params.values())
    kw: Dict[str, Any] = {}
    for name, value in (
            ("origin_only", origin_only),
            ("exclude_origin", exclude_origin),
            ("local_origins", local_origins),
            ("exclude_origin_prefixes", exclude_origin_prefixes)):
        p = params.get(name)
        if accepts_all or (p is not None
                           and p.kind is not
                           inspect.Parameter.POSITIONAL_ONLY):
            kw[name] = value
    return kw


def _prefix_tuple(value: Iterable[str], name: str) -> Tuple[str, ...]:
    """A bare str/bytes here would silently iterate single characters —
    the most damaging config typo — so it is a hard TypeError."""
    if isinstance(value, (str, bytes)):
        raise TypeError(
            f"{name} must be an iterable of prefix strings, "
            f"not {type(value).__name__}")
    return tuple(value)


def _op_is_sendable(
    op: Dict[str, Any],
    *,
    node_id: str,
    origin_only: bool,
    exclude_origin: str | None,
    local_origins: Tuple[str, ...],
    exclude_origin_prefixes: Tuple[str, ...],
) -> bool:
    """In-memory echo/origin filter applied to one scanned op."""
    actor = op.get("origin_actor")
    if origin_only and actor not in (None, "") \
            and actor != node_id \
            and not (isinstance(actor, str) and any(
                actor.startswith(p) for p in local_origins)):
        return False
    if exclude_origin is not None and actor == exclude_origin:
        return False
    if exclude_origin_prefixes and isinstance(actor, str) and \
            any(actor.startswith(p) for p in exclude_origin_prefixes):
        return False
    return True


def _call_snapshot_builder(
    builder: Callable[..., Dict[str, Any] | None],
    *,
    peer: str,
    cursor: int,
    floor: int,
) -> Dict[str, Any] | None:
    accepts = _accepts_kwargs(builder, ("peer", "cursor", "floor"))
    kwargs = {
        name: value
        for name, value in (("peer", peer), ("cursor", cursor), ("floor", floor))
        if accepts[name]
    }
    frame = builder(**kwargs) if kwargs else builder()
    if frame is None:
        return None
    try:
        return validate_snapshot_frame(frame)
    except SnapshotError:
        raise
    except Exception as exc:
        raise SnapshotError(f"snapshot builder returned an invalid frame: {exc}") from exc


def _cold_snapshot_frame(
    builder: Callable[..., Dict[str, Any] | None],
    *,
    peer: str,
) -> Dict[str, Any] | None:
    """Build a cold-start snapshot, degrading only known unsupported-store
    failures back to ordinary op replay."""
    try:
        frame = _call_snapshot_builder(
            builder, peer=peer, cursor=0, floor=0)
    except (NotImplementedError, TypeError) as exc:
        log.warning(
            "opdist: cold snapshot builder unavailable for %s; "
            "falling back to op replay: %s", peer, exc)
        return None
    if frame is None:
        log.warning(
            "opdist: cold snapshot builder returned no snapshot for %s; "
            "falling back to op replay", peer)
        return None
    return frame


def _floor_gap(exc: BaseException, fallback_cursor: int) -> Tuple[int, int] | None:
    floor = getattr(exc, "floor", None)
    if floor is None:
        return None
    cursor = getattr(exc, "cursor", None)
    if cursor is None:
        cursor = fallback_cursor
    try:
        floor_i = int(floor)
        cursor_i = int(cursor)
    except (TypeError, ValueError):
        return None
    if floor_i > 0 and cursor_i < floor_i:
        return cursor_i, floor_i
    return None


def deliver(
    ops_since: Callable[..., List[Dict[str, Any]]],
    book: PeerBook,
    peer: str,
    node_id: str,
    send: Callable[[Dict[str, Any]], None],
    *,
    limit: int = 1000,
    origin_only: bool = False,
    exclude_origin: str | None = None,
    local_origins: Iterable[str] = (),
    exclude_origin_prefixes: Iterable[str] = (),
    ws: str = "",
    sign_envelope: Callable[[Dict[str, Any], str], Any] | None = None,
    scope: str = "",
    snapshot_builder: Callable[..., Dict[str, Any] | None] | None = None,
    cold_snapshot_threshold: int | None = None,
    seal_op: Callable[[Dict[str, Any]], Dict[str, Any]] | None = None,
) -> int:
    """Pull the local tail since the peer's ACKED cursor and send a batch.

    The send cursor is NEVER advanced optimistically: it moves only when
    the peer acknowledges. A crash after send() must redeliver, so the
    floor is book.acked(peer), moved by PeerBook.ack on the ack path,
    not here.

    The batch envelope carries {"v", "ws", "batch_cursor", "envelopes"};
    the receiver acks batch_cursor back over the same channel once its
    ingest commit lands.

    origin_only=True drops re-broadcast ops (a spoke must never send
    foreign-origin ops back to the hub that delivered them). Local =
    origin_actor None or "" (agents-store writes "" for locally minted
    ops), == node_id, or startswith a local_origins prefix (ops minted
    under a projection actor proj@/bind@/import@...). node_id is
    auto-included in the local_origins kwarg forwarded to ops_since so
    store-side and in-memory filters agree.
    exclude_origin=<peer> drops ops the peer originally minted — a hub
    must never echo a device's own datoms back at it.
    exclude_origin_prefixes drops ops whose actor starts with any listed
    prefix — a hub's WsSync drain suppresses proj@<peer>:/bind@<peer>:/
    import@<peer>: echoes the same way. Suppressed ops only starve
    sendable, never the scan: the range is ack-skipped like any other
    filtered op, so the cursor never moves backwards.

    Filtering happens while paging the tail: chunks that come back
    empty-after-filter never starve the scan at `limit` — it keeps
    reading until `limit` sendable ops are collected or the tail runs
    out. A scanned range that is 100% filtered-out is ack-skipped
    (book.ack) so it is never rescanned; delivered-but-unacked ops are
    never skipped — they redeliver until the peer acks batch_cursor.

    snapshot_builder is the opt-in compaction-floor escape hatch. When
    ops_since raises a structured ResyncRequired-style error carrying
    cursor/floor and floor is nonzero, it is called with peer/cursor/floor
    (or no arguments for a zero-arg callable), the validated snapshot frame
    is sent instead of an op batch, and its signed head_ord is returned.
    The producer cursor is not advanced: only the receiver's successful
    install may ack that head.

    cold_snapshot_threshold is the opt-in cold-start fast path. It is armed
    only when the peer's durable cursor is exactly zero: after scanning
    min(limit, threshold) ops (or the first op for threshold zero), enough
    sendable history sends a validated snapshot frame instead of an op batch.
    The cursor contract is identical to floor recovery — no producer-side
    advance, only the receiver's post-install ack moves the peer cursor. A
    builder that returns None or raises NotImplementedError/TypeError is a
    supported-store miss, not a hard failure: delivery falls back to the
    already-scanned normal op replay. Any other invalid snapshot remains
    fail-closed.

    seal_op is the opt-in E2E lane: it maps each packed plaintext v1 frame
    to a sealed frame immediately before the batch is sent. Without it the
    plaintext wire format is unchanged.
    """
    local_origins = _prefix_tuple(local_origins, "local_origins")
    exclude_origin_prefixes = _prefix_tuple(
        exclude_origin_prefixes, "exclude_origin_prefixes")
    if cold_snapshot_threshold is not None:
        if isinstance(cold_snapshot_threshold, bool) or \
                not isinstance(cold_snapshot_threshold, int):
            raise TypeError("cold_snapshot_threshold must be an int or None")
        if cold_snapshot_threshold < 0:
            raise ValueError("cold_snapshot_threshold must be >= 0")
    since = book.acked(peer)
    kwargs = _since_kwargs(
        ops_since, origin_only, exclude_origin,
        local_origins if node_id in local_origins
        else local_origins + (node_id,),
        exclude_origin_prefixes)
    sendable: List[Dict[str, Any]] = []
    scan = since
    max_scanned = since
    cold_probe = (cold_snapshot_threshold is not None
                  and since == 0
                  and snapshot_builder is not None)
    cold_probe_budget = 0
    if cold_probe:
        cold_probe_budget = (1 if cold_snapshot_threshold == 0
                             else max(1, min(limit, cold_snapshot_threshold)))
    cold_probe_scanned = 0
    cold_probe_done = not cold_probe
    try:
        while len(sendable) < limit:
            batch = ops_since(scan, **kwargs)
            if not batch:
                break
            hi = max(o["tx"] for o in batch)
            if hi <= scan:
                break  # no forward progress — bail instead of rescanning
            max_scanned = max(max_scanned, hi)
            for o in batch:
                if len(sendable) >= limit:
                    break
                if o["tx"] <= scan:
                    continue  # defensive: never re-collect a scanned tx
                if not cold_probe_done:
                    cold_probe_scanned += 1
                if _op_is_sendable(
                        o,
                        node_id=node_id,
                        origin_only=origin_only,
                        exclude_origin=exclude_origin,
                        local_origins=local_origins,
                        exclude_origin_prefixes=exclude_origin_prefixes):
                    sendable.append(o)
                if (not cold_probe_done
                        and cold_probe_scanned >= cold_probe_budget):
                    cold_probe_done = True
                    enough_history = (
                        cold_snapshot_threshold == 0
                        or len(sendable) >= cold_snapshot_threshold)
                    if enough_history and snapshot_builder is not None:
                        frame = _cold_snapshot_frame(
                            snapshot_builder, peer=peer)
                        if frame is not None:
                            head_ord = int(frame["envelope"]["head_ord"])
                            send(frame)
                            return head_ord
            scan = hi
    except Exception as exc:
        gap = _floor_gap(exc, since)
        if snapshot_builder is None or gap is None:
            raise
        cursor, floor = gap
        frame = _call_snapshot_builder(
            snapshot_builder, peer=peer, cursor=cursor, floor=floor)
        if frame is None:
            raise SnapshotError("snapshot builder returned None")
        head_ord = int(frame["envelope"]["head_ord"])
        send(frame)
        return head_ord
    if not sendable:
        if max_scanned > since:
            # every scanned op was filtered out: skip the dead range
            # durably or the next tick would rescan it forever.
            book.ack(peer, max_scanned)
        return book.acked(peer)
    batch_cursor = max(o["tx"] for o in sendable)
    eff_scope = scope or (f"ws:{ws}" if ws else "")
    frames = pack_ops(sendable, node_id,
                      sign_envelope=sign_envelope, scope=eff_scope)
    if seal_op is not None:
        frames = [seal_op(frame) for frame in frames]
    send({
        "v": ENVELOPE_VERSION,
        "ws": ws,
        "batch_cursor": batch_cursor,
        "envelopes": frames,
    })
    return batch_cursor


def _accepts_kwargs(fn: Callable, names: Iterable[str]) -> Dict[str, bool]:
    """Which of `names` the callable accepts as keyword arguments.

    Legacy 6-arg ingest test stubs must keep working: signer forwarding is
    dropped silently for them, never a TypeError mid-batch."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return {name: True for name in names}
    accepts_all = any(p.kind is inspect.Parameter.VAR_KEYWORD
                      for p in params.values())
    out = {}
    for name in names:
        param = params.get(name)
        out[name] = accepts_all or (
            param is not None
            and param.kind is not inspect.Parameter.POSITIONAL_ONLY)
    return out


def receive(
    envelopes: List[Dict[str, Any]],
    ingest: IngestFn,
    seen: BoundedSeen | None = None,
    *,
    verify_envelope: Callable[[Dict[str, Any], str], Any] | None = None,
    scope: str = "",
    unseal_op: Callable[[Dict[str, Any]], Dict[str, Any]] | None = None,
    require_e2e: bool = False,
) -> Dict[str, int]:
    """Hand received envelopes to the store ingest callback.

    Every frame is validated strictly against the canonical
    agents-wire v1 contract. Malformed or foreign-version envelopes
    are counted and skipped one by one: a single bad frame must never
    abort the batch and poison-block the ack for the valid envelopes
    behind it.

    ``verify_envelope(validated, scope)`` is the signature/authorization
    gate: a false answer or a raised exception refuses the frame WITHOUT
    calling ingest and WITHOUT marking it seen — redelivery after key
    trust changes must still be able to heal.

    A signed frame's original-author ``auth`` is forwarded to ingest as
    ``origin_signer``/``origin_sig`` (when the ingest callable accepts
    those kwargs), so the store persists re-broadcast provenance intact.

    `seen` is an optional local dedupe set for callers that cannot rely
    on the store's origin index (e.g. dry-run validation); the store
    remains the authoritative deduper.

    unseal_op is the opt-in E2E lane. Sealed v3 frames are decrypted before
    strict v1 validation and signature verification, so plaintext verification
    semantics are unchanged. require_e2e=True refuses plaintext frames loudly
    as unencrypted_e2e_plane; without it plaintext frames remain fully
    backwards-compatible.
    """
    stats = {"applied": 0, "dupes": 0, "refused": 0, "envelopes": 0}
    signer_kw = _accepts_kwargs(ingest, ("origin_signer", "origin_sig"))
    for env in envelopes:
        if is_sealed_op_frame(env):
            if unseal_op is None:
                stats["refused"] += 1
                log.warning("opdist: refused sealed envelope: missing_e2e_key")
                continue
            try:
                env = unseal_op(env)
            except Exception as exc:
                stats["refused"] += 1
                log.warning("opdist: refused sealed envelope: %s", exc)
                continue
        elif require_e2e:
            stats["refused"] += 1
            log.warning("opdist: unencrypted_e2e_plane: refused plaintext envelope")
            continue
        try:
            validated = validate_v1_envelope(env)
        except EnvelopeError as exc:
            stats["refused"] += 1
            log.warning("opdist: refused invalid envelope: %s", exc)
            continue
        if verify_envelope is not None:
            try:
                allowed = verify_envelope(validated, scope)
            except Exception as exc:
                stats["refused"] += 1
                log.warning("opdist: envelope verification error: %s", exc)
                continue
            if not allowed:
                stats["refused"] += 1
                log.warning("opdist: refused envelope failing verification")
                continue
        key = dedupe_key(validated)
        datoms = [(d["e"], d["a"], d["v"], d["added"])
                  for d in validated["datoms"]]
        if seen is not None and key in seen:
            stats["dupes"] += len(datoms)
            continue
        stats["envelopes"] += 1
        kwargs: Dict[str, Any] = {"op": validated["op"], "note": validated["note"]}
        auth = validated.get("auth")
        if auth is not None:
            if signer_kw["origin_signer"]:
                kwargs["origin_signer"] = auth["signer"]
            if signer_kw["origin_sig"]:
                kwargs["origin_sig"] = auth["sig"]
        res = ingest(
            validated["actor"], validated["seq"], validated["hlc"], datoms,
            **kwargs,
        )
        applied = getattr(res, "applied", 0)
        dupes = getattr(res, "dupes", 0)
        refused = getattr(res, "refused", 0)
        stats["applied"] += applied
        stats["dupes"] += dupes
        stats["refused"] += refused
        # A fully-refused op is NOT marked seen: recording it would
        # black-hole a redelivery that could succeed after the refusing
        # condition clears (policy change, schema catch-up).
        if seen is not None and not (applied == 0 and dupes == 0 and refused > 0):
            seen.add(key)
    return stats
