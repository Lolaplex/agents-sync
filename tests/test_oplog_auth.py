"""Unit tests for extracted op-log authentication, revocation, and E2E plane wiring."""
from __future__ import annotations

import ast
import copy
import json
from pathlib import Path

import pytest
from agents_wire._keys import did_from_secret, sign_ed25519
from agents_wire.hlc import fresh_ord
from agents_wire.signing import signing_preimage

try:
    from agents_keys.store import load, mint
    from agents_store import connect
    from agents_store.domains import ensure_domains
    from agents_store.ingest import ingest
    STORE_AVAILABLE = True
except ModuleNotFoundError:
    STORE_AVAILABLE = False

import agents_sync.e2e_plane as e2e_plane
import agents_sync.oplog_auth as oplog_auth

pytestmark = pytest.mark.skipif(
    not STORE_AVAILABLE,
    reason="agents-store/agents-keys source checkouts are not installed",
)

SCOPE = "ws:alpha"
USER_SCOPE = "user:u_one"
H1 = "0000000001000.00000.nodea"
H2 = "0000000002000.00000.nodea"
H3 = "0000000003000.00000.nodea"
SEED_A = bytes(range(1, 33))
SEED_B = bytes(range(33, 65))
SEED_C = bytes(range(65, 97))
DID_A = did_from_secret(SEED_A)
DID_B = did_from_secret(SEED_B)
DID_C = did_from_secret(SEED_C)


@pytest.fixture(autouse=True)
def isolated_state(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTS_KEYS_DIR", str(tmp_path / "keys"))
    oplog_auth.set_device_registry_loader(None)
    oplog_auth.reset_unsigned_grace_count()
    yield
    oplog_auth.set_device_registry_loader(None)
    oplog_auth.reset_unsigned_grace_count()


@pytest.fixture
def conn(tmp_path):
    db = connect(tmp_path / "store.db")
    ensure_domains(db)
    db.commit()
    yield db
    db.close()


def make_frame(*, actor="dev-a", seq=1, hlc=H1, datoms=None, op="assert", note=None):
    if datoms is None:
        datoms = [{"e": f"e{seq}", "a": "title", "v": f"value-{seq}", "added": True}]
    return {
        "v": 1,
        "actor": actor,
        "seq": seq,
        "hlc": hlc,
        "op": op,
        "note": note,
        "datoms": datoms,
    }


def sign_frame(env, seed, scope=SCOPE):
    out = copy.deepcopy(env)
    sig = sign_ed25519(seed, signing_preimage(out, scope))
    out["auth"] = {"v": 1, "signer": did_from_secret(seed), "sig": sig}
    return out


def unsigned(env):
    return {key: value for key, value in copy.deepcopy(env).items() if key != "auth"}


def reasons(db):
    return [row[0] for row in db.execute("SELECT reason FROM refusal")]


def install_registry(rows):
    oplog_auth.set_device_registry_loader(lambda: copy.deepcopy(rows))


def registry_row(did, *, role="host", host_id="", revoked_keys=()):
    return {
        "label": "test",
        "host_id": host_id,
        "role": role,
        "created_at": 1,
        "last_seen": 0,
        "allowlist": [],
        "pubkey_did": did,
        "revoked_keys": list(revoked_keys),
    }


def seed_fleet_key(db, did, device_id, *, role="host", active=True, node="testnode"):
    entity = f"fleet_key:{did}"
    origin = oplog_auth.actor("proj", node, "fleet_key_seed")
    result = ingest(db, origin, oplog_auth.next_seq(db, origin), fresh_ord(db, node), [
        (entity, "fleet_key:did", did, True),
        (entity, "fleet_key:device_id", device_id, True),
        (entity, "fleet_key:role", role, True),
        (entity, "fleet_key:host_id", device_id, True),
        (entity, "fleet_key:active", "true" if active else "false", True),
    ])
    assert not result.refused
    db.commit()


def privileged_datoms(target=DID_C):
    entity = f"signer_rev:{target}"
    return [
        {"e": entity, "a": "signer_rev:did", "v": target, "added": True},
        {"e": entity, "a": "signer_rev:after_ord", "v": H2, "added": True},
    ]


def test_extracted_modules_have_zero_upward_imports():
    forbidden = {"klanker", "agents_relay", "agents_harness"}
    for path in (Path(oplog_auth.__file__), Path(e2e_plane.__file__)):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        offenders = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                offenders.extend(alias.name for alias in node.names if alias.name.split(".")[0] in forbidden)
            elif isinstance(node, ast.ImportFrom) and node.module:
                if node.module.split(".")[0] in forbidden:
                    offenders.append(node.module)
        assert offenders == []


def test_ws_signer_signs_existing_device_key_and_scope_binding():
    frame = make_frame()
    signer = oplog_auth.make_ws_signer()
    assert signer is not None
    assert signer(frame, SCOPE) is None

    mint("device")
    _key, device_did, _path = load("device")
    auth = signer(frame, SCOPE)
    assert auth["v"] == 1
    assert auth["signer"] == device_did

    signed = {**frame, "auth": auth}
    assert oplog_auth.verify_oplog_envelope(signed, SCOPE) == (True, device_did, "")
    ok, signer_did, reason = oplog_auth.verify_oplog_envelope(signed, "ws:beta")
    assert (ok, signer_did, reason) == (False, device_did, "bad_signature")

    tampered = copy.deepcopy(signed)
    tampered["datoms"][0]["v"] = "hub-rewrite"
    assert oplog_auth.verify_oplog_envelope(tampered, SCOPE)[2] == "bad_signature"


def test_user_signer_signs_user_plane_scope():
    mint("user-u_one")
    _key, user_did, _path = load("user-u_one")
    signer = oplog_auth.make_user_signer("u_one")
    frame = make_frame(seq=2)
    auth = signer(frame, USER_SCOPE)
    signed = {**frame, "auth": auth}

    assert auth["signer"] == user_did
    assert oplog_auth.verify_oplog_envelope(signed, USER_SCOPE) == (True, user_did, "")
    assert oplog_auth.verify_oplog_envelope(signed, SCOPE)[2] == "bad_signature"


def test_valid_signed_ws_frame_passes_verifier(conn):
    install_registry({"dev-a": registry_row(DID_A, host_id="dev-a")})
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="dev-a", is_hub=True)
    signed = sign_frame(make_frame(actor="dev-a"), SEED_A)
    assert verifier(signed, SCOPE) is True
    assert reasons(conn) == []


def test_tampered_signed_frame_is_hard_refusal(conn):
    install_registry({"dev-a": registry_row(DID_A, host_id="dev-a")})
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="dev-a", is_hub=True)
    signed = sign_frame(make_frame(actor="dev-a"), SEED_A)
    signed["datoms"][0]["v"] = "tampered"
    assert verifier(signed, SCOPE) is False
    assert "bad_signature" in reasons(conn)


def test_unsigned_keyed_peer_refused_as_anti_downgrade(conn):
    install_registry({"dev-a": registry_row(DID_A)})
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="dev-a", is_hub=True)
    assert verifier(make_frame(actor="dev-a"), SCOPE) is False
    assert "unsigned_downgrade" in reasons(conn)
    assert oplog_auth.unsigned_grace_count() == 0


def test_unsigned_legacy_unkeyed_peer_gets_counted_grace(conn):
    install_registry({})
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="legacy", is_hub=True)
    assert verifier(make_frame(actor="legacy"), SCOPE) is True
    assert oplog_auth.unsigned_grace_count() == 1
    assert reasons(conn) == []


def test_strict_mode_refuses_even_legacy_unsigned_frames(conn):
    install_registry({})
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="legacy", is_hub=True, require_signed=True)
    assert verifier(make_frame(actor="legacy"), SCOPE) is False
    assert "unsigned_frame" in reasons(conn)
    assert oplog_auth.unsigned_grace_count() == 0


def test_unsigned_privileged_trust_write_never_gets_grace(conn):
    install_registry({})
    verifier = oplog_auth.make_ws_verifier(conn, "alpha", is_hub=True)
    frame = make_frame(datoms=[
        {"e": f"fleet_key:{DID_A}", "a": "fleet_key:did", "v": DID_A, "added": True},
    ])
    assert verifier(frame, SCOPE) is False
    assert "unsigned_privileged" in reasons(conn)
    assert oplog_auth.unsigned_grace_count() == 0


def test_actor_spoof_and_signer_mismatch_refused_at_hub(conn):
    install_registry({"dev-a": registry_row(DID_A, host_id="dev-a")})
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="dev-a", is_hub=True)

    spoofed = sign_frame(make_frame(actor="dev-b", seq=11), SEED_A)
    assert verifier(spoofed, SCOPE) is False

    wrong_key = sign_frame(make_frame(actor="dev-a", seq=12), SEED_B)
    assert verifier(wrong_key, SCOPE) is False

    assert "actor_spoof" in reasons(conn)
    assert "signer_mismatch" in reasons(conn)


def test_signer_revocation_is_ord_scoped_and_preserves_precutoff_history(conn):
    cutoff = oplog_auth.revoke_signer(conn, DID_A, after_ord=H2, node="testnode")
    assert cutoff == H2
    assert oplog_auth.store_revoked_signers(conn)[DID_A] == H2
    assert oplog_auth.is_signer_revoked(conn, DID_A, H1) is False
    assert oplog_auth.is_signer_revoked(conn, DID_A, H2) is False
    assert oplog_auth.is_signer_revoked(conn, DID_A, H3) is True
    assert oplog_auth.is_signer_revoked(conn, DID_A, "") is True

    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", is_hub=False, trusted_signers=lambda: {DID_A})
    pre_cutoff = sign_frame(make_frame(seq=21, hlc=H1), SEED_A)
    post_cutoff = sign_frame(make_frame(seq=22, hlc=H3), SEED_A)
    assert verifier(pre_cutoff, SCOPE) is True
    assert verifier(post_cutoff, SCOPE) is False
    assert "signer_revoked" in reasons(conn)


def test_revocation_cutoff_is_monotonic(conn):
    first = oplog_auth.revoke_signer(conn, DID_A, after_ord=H1, node="testnode")
    second = oplog_auth.revoke_signer(conn, DID_A, after_ord=H3, node="testnode")
    assert (first, second) == (H1, H3)
    assert oplog_auth.store_revoked_signers(conn)[DID_A] == H1
    assert oplog_auth.is_signer_revoked(conn, DID_A, H2) is True


def test_registry_revoked_key_refuses_unconditionally(conn):
    install_registry({"dev-a": registry_row(DID_B, revoked_keys=(DID_A,))})
    assert oplog_auth.is_signer_revoked(conn, DID_A, H1) is True
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", is_hub=False, trusted_signers=lambda: {DID_A})
    signed = sign_frame(make_frame(seq=23, hlc=H1), SEED_A)
    assert verifier(signed, SCOPE) is False
    assert "signer_revoked" in reasons(conn)


def test_privileged_write_requires_host_role_at_hub(conn):
    install_registry({
        "dev-host": registry_row(DID_A, role="host", host_id="dev-host"),
        "dev-guest": registry_row(DID_B, role="ws_member", host_id="dev-guest"),
    })
    host_verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="dev-host", is_hub=True)
    guest_verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="dev-guest", is_hub=True)

    host_frame = sign_frame(
        make_frame(actor="dev-host", seq=31, datoms=privileged_datoms()), SEED_A)
    guest_frame = sign_frame(
        make_frame(actor="dev-guest", seq=32, datoms=privileged_datoms()), SEED_B)

    assert host_verifier(host_frame, SCOPE) is True
    assert guest_verifier(guest_frame, SCOPE) is False
    assert "signer_unauthorized" in reasons(conn)


def test_privileged_scrub_requires_host_role_at_hub(conn):
    install_registry({
        "dev-guest": registry_row(DID_B, role="ws_member", host_id="dev-guest"),
    })
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", peer_device_id="dev-guest", is_hub=True)
    scrub = sign_frame(
        make_frame(actor="dev-guest", seq=33, datoms=[], op="scrub", note="e-victim"),
        SEED_B,
    )
    assert verifier(scrub, SCOPE) is False
    assert "signer_unauthorized" in reasons(conn)


def test_spoke_privileged_gate_uses_replicated_fleet_directory(conn):
    install_registry({})
    seed_fleet_key(conn, DID_A, "dev-host", role="host")
    seed_fleet_key(conn, DID_B, "dev-guest", role="ws_member")
    trusted = lambda: oplog_auth.store_trusted_signers(conn)
    verifier = oplog_auth.make_ws_verifier(
        conn, "alpha", is_hub=False, trusted_signers=trusted)

    host_frame = sign_frame(
        make_frame(actor="dev-host", seq=34, datoms=privileged_datoms()), SEED_A)
    guest_frame = sign_frame(
        make_frame(actor="dev-guest", seq=35, datoms=privileged_datoms()), SEED_B)

    assert verifier(host_frame, SCOPE) is True
    assert verifier(guest_frame, SCOPE) is False
    assert "signer_unauthorized" in reasons(conn)


def test_user_verifier_pins_expected_did_and_blocks_downgrade(conn):
    user_verifier = oplog_auth.make_user_verifier(
        conn, "u_one", expected_did=lambda: DID_A)

    correct = sign_frame(make_frame(seq=41), SEED_A, USER_SCOPE)
    wrong = sign_frame(make_frame(seq=42), SEED_B, USER_SCOPE)
    assert user_verifier(correct, USER_SCOPE) is True
    assert user_verifier(wrong, USER_SCOPE) is False
    assert user_verifier(unsigned(correct), USER_SCOPE) is False

    assert "signer_mismatch" in reasons(conn)
    assert "unsigned_downgrade" in reasons(conn)


def test_user_verifier_tofu_callback_receives_first_verified_signer(conn):
    pinned = []
    verifier = oplog_auth.make_user_verifier(
        conn, "u_one", expected_did=lambda: "", on_verified_signer=pinned.append)
    signed = sign_frame(make_frame(seq=43), SEED_A, USER_SCOPE)
    assert verifier(signed, USER_SCOPE) is True
    assert pinned == [DID_A]


def test_user_signer_pin_roundtrip_and_resolution(conn, tmp_path):
    user_dir = tmp_path / "user"
    oplog_auth.record_user_signer_pin(user_dir, "u_one", DID_A)
    assert json.loads((user_dir / "signer_pin.json").read_text(encoding="utf-8"))["did"] == DID_A
    assert oplog_auth.resolve_user_expected_did(conn, "u_one", user_dir) == DID_A


def test_revoke_signer_rejects_non_did_target(conn):
    with pytest.raises(ValueError):
        oplog_auth.revoke_signer(conn, "not-a-did", node="testnode")


def test_heal_hub_fleet_key_repairs_missing_row_and_refuses_duplicates(conn):
    assert oplog_auth.heal_hub_fleet_key(conn, hub_id="hub1", hub_did=DID_A, node="testnode") is True
    before = oplog_auth.store_fleet_key_directory(conn)
    assert before[DID_A]["device_id"] == "hub1"
    assert before[DID_A]["role"] == "host"
    assert oplog_auth.heal_hub_fleet_key(conn, hub_id="hub1", hub_did=DID_A, node="testnode") is False
    assert oplog_auth.store_fleet_key_directory(conn) == before


def test_heal_hub_fleet_key_refuses_identity_substitution(conn):
    assert oplog_auth.heal_hub_fleet_key(conn, hub_id="hub1", hub_did=DID_A, node="testnode") is True
    assert oplog_auth.heal_hub_fleet_key(conn, hub_id="hub1", hub_did=DID_B, node="testnode") is False
    directory = oplog_auth.store_fleet_key_directory(conn)
    assert DID_A in directory
    assert DID_B not in directory


def test_extracted_e2e_plane_accepts_keywrap_for_host_device_key():
    from agents_sync.e2e import build_keywrap_bundle
    from agents_wire.crypto import generate_plane_key

    mint("device")
    _key, device_did, _path = load("device")
    plane_key = generate_plane_key()
    bundles = build_keywrap_bundle(
        plane_key, [device_did], plane_id="alpha", key_gen=3)
    assert e2e_plane.accept_keywrap_bundles(bundles, "workspace", "alpha") == 3
    assert e2e_plane.load_plane_keys("workspace", "alpha")[3] == plane_key


def test_extracted_e2e_plane_key_seal_rotate_and_unseal_roundtrip():
    gen1 = e2e_plane.enable_plane_e2e("workspace", "alpha")
    assert gen1 == 1
    assert e2e_plane.plane_e2e_enabled("workspace", "alpha") is True
    assert e2e_plane.plane_require_e2e("workspace", "alpha") is True

    frame = make_frame(seq=51)
    sealed = e2e_plane.seal_frame(frame, "workspace", "alpha", DID_A)
    assert sealed["v"] == 3
    assert "datoms" not in sealed

    assert e2e_plane.rotate_plane_key("workspace", "alpha") == 2
    unsealed = e2e_plane.unseal_frame(sealed, "workspace", "alpha")
    assert unsealed["datoms"] == frame["datoms"]
    assert unsealed["actor"] == frame["actor"]
