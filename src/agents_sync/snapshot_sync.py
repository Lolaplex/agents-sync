"""Signed snapshot wire frames for compaction-floor recovery."""
from __future__ import annotations

from typing import Any, Mapping

from agents_wire.errors import SnapshotError

__all__ = [
    "validate_snapshot_frame",
    "build_snapshot_frame",
    "apply_snapshot_frame",
]

_SNAPSHOT_KINDS = {"workspace": "ws:snapshot", "user": "user:snapshot"}
_FRAME_KEYS = {"kind", "envelope", "datoms", "plane", "plane_id"}


def _err(path: str, message: str) -> SnapshotError:
    return SnapshotError(f"{path}: {message}")


def validate_snapshot_frame(frame: Any) -> dict[str, Any]:
    if not isinstance(frame, dict):
        raise _err("$", "snapshot frame must be a JSON object")
    missing = _FRAME_KEYS - set(frame)
    if missing:
        raise _err("$", f"missing required key(s) {sorted(missing)}")
    unknown = set(frame) - _FRAME_KEYS
    if unknown:
        raise _err("$", f"unknown key(s) {sorted(unknown)}")
    plane = frame["plane"]
    if plane not in _SNAPSHOT_KINDS:
        raise _err("$.plane", "must be 'workspace' or 'user'")
    if frame["kind"] != _SNAPSHOT_KINDS[plane]:
        raise _err("$.kind", f"must be {_SNAPSHOT_KINDS[plane]!r}")
    if not isinstance(frame["plane_id"], str) or not frame["plane_id"]:
        raise _err("$.plane_id", "must be non-empty text")
    if not isinstance(frame["envelope"], Mapping):
        raise _err("$.envelope", "must be a signed snapshot envelope object")
    if not isinstance(frame["datoms"], list):
        raise _err("$.datoms", "must be an array")
    envelope = frame["envelope"]
    if envelope.get("plane") != plane:
        raise _err("$.plane", "outer plane does not match signed envelope")
    if envelope.get("plane_id") != frame["plane_id"]:
        raise _err("$.plane_id", "outer plane id does not match signed envelope")
    return frame


def build_snapshot_frame(
    store: Any,
    secret_key_bytes: bytes,
    *,
    plane: str,
    plane_id: str,
    origin_host_id: str,
    issued_at: int | None = None,
) -> dict[str, Any]:
    """Export a store snapshot and wrap it in the transport frame shape."""
    if plane not in _SNAPSHOT_KINDS:
        raise _err("plane", "must be 'workspace' or 'user'")
    export = getattr(store, "export_snapshot", None)
    if not callable(export):
        raise TypeError("store must expose export_snapshot(...)")
    kwargs = {
        "plane": plane,
        "plane_id": plane_id,
        "origin_host_id": origin_host_id,
    }
    if issued_at is not None:
        kwargs["issued_at"] = issued_at
    snapshot = export(secret_key_bytes, **kwargs)
    if not isinstance(snapshot, Mapping):
        raise _err("$", "store export_snapshot must return a mapping")
    frame = {
        "kind": _SNAPSHOT_KINDS[plane],
        "envelope": snapshot.get("envelope"),
        "datoms": snapshot.get("datoms"),
        "plane": plane,
        "plane_id": plane_id,
    }
    return dict(validate_snapshot_frame(frame))


def apply_snapshot_frame(
    store: Any,
    frame: dict[str, Any],
    *,
    trusted_signers=None,
    expected_plane: str | None = None,
    expected_plane_id: str | None = None,
    peer_book=None,
    peer_id: str | None = None,
    allow_downgrade: bool = False,
) -> dict[str, Any]:
    """Fail-closed snapshot install plus optional peer-cursor advancement.

    The cursor moves only after install_snapshot commits. PeerBook.ack advances
    both acked and cursor to the signed snapshot head, so the next incremental
    drain starts exactly after the installed baseline.
    """
    frame = validate_snapshot_frame(frame)
    if (peer_book is None) != (peer_id is None):
        raise ValueError("peer_book and peer_id must be supplied together")
    if peer_id is not None and (not isinstance(peer_id, str) or not peer_id):
        raise ValueError("peer_id must be non-empty text")
    if peer_book is not None and not callable(getattr(peer_book, "ack", None)):
        raise TypeError("peer_book must expose ack(peer, cursor)")
    install = getattr(store, "install_snapshot", None)
    if not callable(install):
        raise TypeError("store must expose install_snapshot(...)")
    result = install(
        {"envelope": frame["envelope"], "datoms": frame["datoms"]},
        trusted_signers=trusted_signers,
        expected_plane=expected_plane,
        expected_plane_id=expected_plane_id,
        allow_downgrade=allow_downgrade,
    )
    out = dict(result)
    head_ord = int(frame["envelope"]["head_ord"])
    if peer_book is not None:
        peer_book.ack(peer_id, head_ord)
        out["peer_cursor"] = head_ord
    return out
