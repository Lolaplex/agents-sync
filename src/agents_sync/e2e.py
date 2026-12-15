"""End-to-end encrypted op-frame lane over agents-wire crypto."""
from __future__ import annotations

from copy import deepcopy
from typing import Any, Iterable, Mapping

from agents_wire._keys import did_from_secret
from agents_wire.crypto import (
    decrypt_op_payload,
    encrypt_op_payload,
    generate_plane_key,
    unwrap_plane_key,
    wrap_plane_key,
)
from agents_wire.errors import CryptoError
from agents_wire.signing import validate_auth

E2E_OP_FRAME_VERSION = 3

__all__ = [
    "E2E_OP_FRAME_VERSION",
    "generate_plane_key",
    "wrap_plane_key",
    "unwrap_plane_key",
    "encrypt_op_payload",
    "decrypt_op_payload",
    "is_sealed_op_frame",
    "seal_op_frame",
    "unseal_op_frame",
    "build_keywrap_bundle",
    "extract_plane_key",
]

_SEALED_REQUIRED = {"v", "ord", "plane_id", "signer", "e2e"}
_SEALED_KEYS = _SEALED_REQUIRED | {"scope", "auth"}
_ROUTING_KEYS = {"ord", "plane_id", "scope", "signer", "auth", "e2e"}


def _err(path: str, message: str) -> CryptoError:
    return CryptoError(f"{path}: {message}")


def _ord(value: Any, path: str = "$.ord") -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise _err(path, "must be a non-negative integer")
    return value


def _frame_ord(frame: Mapping[str, Any]) -> int:
    has_ord = "ord" in frame
    has_seq = "seq" in frame
    if not has_ord and not has_seq:
        raise _err("$.ord", "missing op ordinal (ord or seq)")
    ord_value = _ord(frame["ord"] if has_ord else frame["seq"],
                     "$.ord" if has_ord else "$.seq")
    if has_ord and has_seq and frame["seq"] != ord_value:
        raise _err("$.seq", "seq does not match ord")
    return ord_value


def _validate_sealed(frame: Any) -> dict[str, Any]:
    if not isinstance(frame, dict):
        raise _err("$", "sealed op frame must be a JSON object")
    missing = _SEALED_REQUIRED - set(frame)
    if missing:
        raise _err("$", f"missing required key(s) {sorted(missing)}")
    unknown = set(frame) - _SEALED_KEYS
    if unknown:
        raise _err("$", f"unknown key(s) {sorted(unknown)}")
    if frame["v"] != E2E_OP_FRAME_VERSION:
        raise _err("$.v", f"must be {E2E_OP_FRAME_VERSION}")
    _ord(frame["ord"])
    if not isinstance(frame["plane_id"], str) or not frame["plane_id"]:
        raise _err("$.plane_id", "must be non-empty text")
    if not isinstance(frame["signer"], str) or not frame["signer"]:
        raise _err("$.signer", "must be non-empty text")
    if "scope" in frame and (not isinstance(frame["scope"], str) or not frame["scope"]):
        raise _err("$.scope", "must be non-empty text")
    if "auth" in frame:
        validate_auth(frame["auth"], "$.auth")
    if not isinstance(frame["e2e"], Mapping):
        raise _err("$.e2e", "must be an encrypted payload object")
    return frame


def is_sealed_op_frame(frame: Any) -> bool:
    """Whether a frame carries the v3 encrypted-op transport shape."""
    return (
        isinstance(frame, dict)
        and frame.get("v") == E2E_OP_FRAME_VERSION
        and isinstance(frame.get("e2e"), Mapping)
        and "ord" in frame
    )


def seal_op_frame(
    frame: Mapping[str, Any],
    plane_key_32: bytes,
    *,
    plane_id: str,
    signer_did: str,
    key_gen: int = 1,
) -> dict[str, Any]:
    """Encrypt an op frame's semantic body, leaving only routing metadata.

    The plaintext body (including datoms/payload plus actor, seq, hlc, op and
    note when present) is AEAD-bound to plane id, ordinal, signer DID and key
    generation. The clear frame carries only version, ordinal, plane/scope,
    signer, optional auth and ciphertext.
    """
    if not isinstance(frame, Mapping):
        raise _err("frame", "must be a JSON object")
    ord_value = _frame_ord(frame)
    if frame.get("signer") is not None and frame.get("signer") != signer_did:
        raise _err("$.signer", "plaintext signer does not match signer_did")
    if "scope" in frame and (not isinstance(frame["scope"], str) or not frame["scope"]):
        raise _err("$.scope", "must be non-empty text")
    validated_auth = None
    if frame.get("auth") is not None:
        validated_auth = validate_auth(frame["auth"], "$.auth")
        if validated_auth["signer"] != signer_did:
            raise _err("$.auth.signer", "auth signer does not match signer_did")
    body = {
        key: deepcopy(value)
        for key, value in frame.items()
        if key not in _ROUTING_KEYS
    }
    for key in ("ord", "plane_id", "scope", "signer"):
        if key in frame:
            body[key] = deepcopy(frame[key])
    if "datoms" not in body and "payload" not in body:
        raise _err("frame", "must carry a datoms or payload body")
    sealed = encrypt_op_payload(
        plane_key_32,
        body,
        plane_id=plane_id,
        op_ord=ord_value,
        signer_did=signer_did,
        key_gen=key_gen,
    )
    out: dict[str, Any] = {
        "v": E2E_OP_FRAME_VERSION,
        "ord": ord_value,
        "plane_id": plane_id,
        "signer": signer_did,
        "e2e": sealed,
    }
    if isinstance(frame.get("scope"), str) and frame.get("scope"):
        out["scope"] = frame["scope"]
    if validated_auth is not None:
        out["auth"] = validated_auth
    return out


def _keys_by_gen(plane_keys_by_gen: Mapping[int, bytes]) -> dict[int, bytes]:
    if not isinstance(plane_keys_by_gen, Mapping):
        raise _err("plane_keys_by_gen", "must be a mapping of key generation to 32-byte key")
    out: dict[int, bytes] = {}
    for gen, key in plane_keys_by_gen.items():
        if not isinstance(gen, int) or isinstance(gen, bool) or gen < 1:
            raise _err("plane_keys_by_gen", "key generations must be positive integers")
        out[gen] = key
    return out


def unseal_op_frame(
    frame: dict[str, Any],
    plane_keys_by_gen: Mapping[int, bytes],
    *,
    expected_plane_id: str,
    expected_signer_did: str,
) -> dict[str, Any]:
    """Fail-closed decrypt of a sealed op frame back to its plaintext body."""
    if not is_sealed_op_frame(frame):
        raise CryptoError("unencrypted_e2e_plane: plaintext op frame refused")
    sealed_frame = _validate_sealed(frame)
    if sealed_frame["plane_id"] != expected_plane_id:
        raise _err("$.plane_id", "plane id mismatch")
    if sealed_frame["signer"] != expected_signer_did:
        raise _err("$.signer", "signer mismatch")
    key_gen = sealed_frame["e2e"].get("key_gen")
    keys = _keys_by_gen(plane_keys_by_gen)
    if key_gen not in keys:
        raise CryptoError(f"missing_e2e_key: key generation {key_gen!r} unavailable")
    payload = decrypt_op_payload(
        keys[key_gen],
        sealed_frame["e2e"],
        expected_plane_id=expected_plane_id,
        expected_ord=sealed_frame["ord"],
        expected_signer_did=expected_signer_did,
    )
    if "datoms" not in payload and "payload" not in payload:
        raise _err("$.ct", "decrypted plaintext carries neither datoms nor payload")
    if "seq" in payload and payload["seq"] != sealed_frame["ord"]:
        raise _err("$.ct", "decrypted seq does not match the clear ordinal")
    if "ord" in payload and payload["ord"] != sealed_frame["ord"]:
        raise _err("$.ct", "decrypted ord does not match the clear ordinal")
    if "plane_id" in payload and payload["plane_id"] != expected_plane_id:
        raise _err("$.ct", "decrypted plane id does not match the clear plane id")
    if "signer" in payload and payload["signer"] != expected_signer_did:
        raise _err("$.ct", "decrypted signer does not match the clear signer")
    if "scope" in payload and payload["scope"] != sealed_frame.get("scope"):
        raise _err("$.ct", "decrypted scope does not match the clear scope")
    out = deepcopy(payload)
    if "auth" in sealed_frame:
        out["auth"] = deepcopy(sealed_frame["auth"])
    return out


def build_keywrap_bundle(
    plane_key_32: bytes,
    recipient_dids: Iterable[str],
    *,
    plane_id: str,
    key_gen: int = 1,
) -> list[dict[str, Any]]:
    """Wrap one plane key independently for every recipient DID."""
    if isinstance(recipient_dids, (str, bytes)):
        raise TypeError("recipient_dids must be an iterable of DID strings, not a bare string")
    return [
        wrap_plane_key(plane_key_32, recipient_did, plane_id=plane_id, key_gen=key_gen)
        for recipient_did in recipient_dids
    ]


def extract_plane_key(
    bundles: Iterable[Mapping[str, Any]],
    my_secret_bytes: bytes,
    *,
    expected_plane_id: str,
) -> tuple[int, bytes]:
    """Find this device's wrap in a bundle list and unwrap it fail-closed."""
    my_did = did_from_secret(my_secret_bytes, CryptoError)
    for bundle in bundles or []:
        if isinstance(bundle, Mapping) and bundle.get("recipient_did") == my_did:
            key = unwrap_plane_key(bundle, my_secret_bytes, expected_plane_id=expected_plane_id)
            return int(bundle["key_gen"]), key
    raise CryptoError("missing_e2e_key: no keywrap bundle for recipient")
