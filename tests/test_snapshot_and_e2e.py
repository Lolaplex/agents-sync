"""Phase 5.4/5.5 snapshot transport and E2E op-log encryption tests."""
from __future__ import annotations

import copy
import json
import logging
import tempfile
from pathlib import Path

import pytest
from agents_wire._keys import did_from_secret, sign_ed25519, verify_ed25519_did
from agents_wire.crypto import generate_plane_key
from agents_wire.errors import CryptoError, SnapshotError
from agents_wire.signing import attach_auth, signing_preimage

try:
    from agents_store import Change, compact_store, connect, head_ord
    from agents_store.code_hash import code_hash_for_impl_ref
    from agents_store.grant import grant
    from agents_store.ingest import cursor, ops_since
    from agents_store.store import Store
    STORE_AVAILABLE = True
except ModuleNotFoundError:
    STORE_AVAILABLE = False

from agents_sync.e2e import (
    build_keywrap_bundle,
    extract_plane_key,
    seal_op_frame,
    unseal_op_frame,
)
from agents_sync.opdist import (
    PeerBook,
    apply_snapshot_frame,
    build_snapshot_frame,
    deliver,
    pack_ops,
    receive,
)

_IMPL = "agents_store.wrappers.markdown.MarkdownWrapper"
_CODE_HASH = code_hash_for_impl_ref(_IMPL) if STORE_AVAILABLE else ""
_ATTRS = ("title", "body", "status", "md:path")
REQUIRES_STORE = pytest.mark.skipif(not STORE_AVAILABLE, reason="agents-store is not installed")

SNAPSHOT_SEED = bytes(range(32))
DEVICE_A_SEED = bytes(range(1, 33))
DEVICE_B_SEED = bytes(range(32, 0, -1))
HUB_SEED = bytes(reversed(range(32)))
SNAPSHOT_DID = did_from_secret(SNAPSHOT_SEED)
DEVICE_A_DID = did_from_secret(DEVICE_A_SEED)
DEVICE_B_DID = did_from_secret(DEVICE_B_SEED)
HUB_DID = did_from_secret(HUB_SEED)
PLANE_ID = "alpha"
SCOPE = "ws:alpha"


def make_node(node_id):
    conn = connect()
    conn.execute(
        "INSERT INTO wrapper (id, namespace, impl_ref) VALUES ('test', 'test', ?)",
        (_IMPL,),
    )
    cert = conn.execute(
        "INSERT INTO certificate (tier, subject, ref, result, code_hash)"
        " VALUES ('witness', 'wrapper:test', 't', 'pass', ?)",
        (_CODE_HASH,),
    ).lastrowid
    for attr in _ATTRS:
        grant(conn, "test", attr, cert)
    return conn, Store(conn, node_id)


def write_ops(store, start, stop, entities):
    for ordinal in range(start, stop + 1):
        if ordinal % 2:
            entity = store.transact(
                [Change(e=None, a="title", v=f"doc{(ordinal + 1)//2}")],
                wrapper="test",
            ).entity
            entities.append(entity)
        else:
            store.transact(
                [Change(e=entities[-1], a="status", v="open")],
                wrapper="test",
            )
    return entities


def live_rows(conn):
    return conn.execute("SELECT e, a, v FROM v_current ORDER BY e, a, v").fetchall()


def db_fingerprint(conn):
    return {
        "entity": conn.execute("SELECT id, created_tx FROM entity ORDER BY id").fetchall(),
        "tx": conn.execute(
            "SELECT id, agent, wrapper, op, note, hlc, origin_actor, origin_seq"
            " FROM tx ORDER BY id"
        ).fetchall(),
        "datom": conn.execute(
            "SELECT e, a, v, tx, added, ord FROM datom ORDER BY e, a, v, tx, added"
        ).fetchall(),
        "meta": conn.execute("SELECT key, value FROM meta ORDER BY key").fetchall(),
    }


def snapshot_pair(head=50, seed=SNAPSHOT_SEED):
    conn, store = make_node("nodeA")
    entities = write_ops(store, 1, head, [])
    compact_store(conn, 30)
    frame = build_snapshot_frame(
        store,
        seed,
        plane="workspace",
        plane_id="ws-alpha",
        origin_host_id="nodeA",
        issued_at=1000,
    )
    return conn, store, entities, frame


@REQUIRES_STORE
def test_snapshot_frame_floor_install_cursor_and_incremental_convergence():
    ca, sa, entities, frame = snapshot_pair()
    cb, sb = make_node("nodeB")
    try:
        assert frame["kind"] == "ws:snapshot"
        assert frame["plane"] == "workspace"
        assert frame["plane_id"] == "ws-alpha"
        assert frame["envelope"]["floor_ord"] == 30
        assert frame["envelope"]["head_ord"] == 50
        assert len(frame["datoms"]) == 50

        with tempfile.TemporaryDirectory() as td:
            book = PeerBook(Path(td) / "sync_peers.json")
            book.ack("peerB", 20)
            sent = []

            def tail(since, **_kwargs):
                return ops_since(ca, since)

            def snapshot_builder(*, peer, cursor, floor):
                assert (peer, cursor, floor) == ("peerB", 20, 30)
                return frame

            served_head = deliver(
                tail,
                book,
                "peerB",
                "nodeA",
                sent.append,
                snapshot_builder=snapshot_builder,
            )
            assert served_head == 50
            assert sent == [frame]
            assert book.acked("peerB") == 20

            result = apply_snapshot_frame(
                sb,
                sent[0],
                trusted_signers={SNAPSHOT_DID},
                expected_plane="workspace",
                expected_plane_id="ws-alpha",
                peer_book=book,
                peer_id="peerB",
            )
            assert result["head_ord"] == 50
            assert result["floor_ord"] == 30
            assert result["peer_cursor"] == 50
            assert book.acked("peerB") == 50
            assert cursor(cb) == 50
            assert head_ord(cb) == 50
            assert live_rows(cb) == live_rows(ca)

            write_ops(sa, 51, 60, entities)
            incremental = []
            batch_cursor = deliver(tail, book, "peerB", "nodeA", incremental.append)
            assert batch_cursor == 60
            batch = incremental[0]
            assert batch["batch_cursor"] == 60
            assert [env["seq"] for env in batch["envelopes"]] == list(range(51, 61))
            assert all("datoms" in env for env in batch["envelopes"])

            stats = receive(batch["envelopes"], sb.ingest)
            assert stats["refused"] == 0
            assert stats["applied"] == 10
            assert stats["envelopes"] == 10
            book.ack("peerB", batch["batch_cursor"])
            assert book.acked("peerB") == 60
            assert live_rows(cb) == live_rows(ca)
            assert head_ord(cb) == 60
    finally:
        ca.close()
        cb.close()


@REQUIRES_STORE
def test_untrusted_snapshot_signer_refused_and_store_cursor_untouched():
    ca, _sa, _entities, frame = snapshot_pair()
    cb, sb = make_node("nodeB")
    try:
        before = db_fingerprint(cb)
        with tempfile.TemporaryDirectory() as td:
            book = PeerBook(Path(td) / "sync_peers.json")
            book.ack("peerB", 20)
            wrong_trust = did_from_secret(DEVICE_A_SEED)
            with pytest.raises(SnapshotError):
                apply_snapshot_frame(
                    sb,
                    frame,
                    trusted_signers={wrong_trust},
                    expected_plane="workspace",
                    expected_plane_id="ws-alpha",
                    peer_book=book,
                    peer_id="peerB",
                )
            assert db_fingerprint(cb) == before
            assert book.acked("peerB") == 20
    finally:
        ca.close()
        cb.close()


def signed_plaintext_frame():
    op = {
        "tx": 51,
        "origin_actor": None,
        "origin_seq": 51,
        "hlc": "0000000000051.00000.nodea",
        "op": "assert",
        "note": None,
        "datoms": [{"e": "e51", "a": "title", "v": "top-secret-datoms", "added": True}],
    }
    frame = pack_ops([op], "nodeA")[0]
    sig = sign_ed25519(DEVICE_A_SEED, signing_preimage(frame, SCOPE))
    return attach_auth(frame, signer=DEVICE_A_DID, sig=sig)


def verify_signed_frame(validated, scope):
    auth = validated["auth"]
    verify_ed25519_did(auth["signer"], signing_preimage(validated, scope), auth["sig"], CryptoError)
    return auth["signer"] == DEVICE_A_DID


@REQUIRES_STORE
def test_e2e_keywrap_seal_hub_forward_unseal_receive_and_apply():
    plane_key = generate_plane_key()
    bundles = build_keywrap_bundle(
        plane_key,
        [DEVICE_B_DID],
        plane_id=PLANE_ID,
        key_gen=1,
    )
    assert len(bundles) == 1
    assert bundles[0]["recipient_did"] == DEVICE_B_DID

    plaintext = signed_plaintext_frame()
    ops = [{
        "tx": 51,
        "origin_actor": None,
        "origin_seq": 51,
        "hlc": plaintext["hlc"],
        "op": plaintext["op"],
        "note": plaintext["note"],
        "origin_signer": DEVICE_A_DID,
        "origin_sig": plaintext["auth"]["sig"],
        "datoms": plaintext["datoms"],
    }]
    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        sent = []
        deliver(
            lambda since, **_kw: ops if since == 0 else [],
            book,
            "hub",
            "nodeA",
            sent.append,
            seal_op=lambda frame: seal_op_frame(
                frame,
                plane_key,
                plane_id=PLANE_ID,
                signer_did=DEVICE_A_DID,
                key_gen=1,
            ),
        )
        sealed = sent[0]["envelopes"][0]

    assert sealed["v"] == 3
    assert sealed["ord"] == 51
    assert sealed["plane_id"] == PLANE_ID
    assert sealed["signer"] == DEVICE_A_DID
    assert sealed["auth"] == plaintext["auth"]
    assert set(sealed) == {"v", "ord", "plane_id", "signer", "auth", "e2e"}
    wire_text = json.dumps(sealed, sort_keys=True)
    assert "top-secret-datoms" not in wire_text
    assert "datoms" not in sealed
    assert "actor" not in sealed
    assert "hlc" not in sealed
    assert "op" not in sealed
    assert "note" not in sealed

    hub_key = generate_plane_key()
    with pytest.raises(CryptoError):
        unseal_op_frame(
            copy.deepcopy(sealed),
            {1: hub_key},
            expected_plane_id=PLANE_ID,
            expected_signer_did=DEVICE_A_DID,
        )

    key_gen, extracted = extract_plane_key(
        bundles,
        DEVICE_B_SEED,
        expected_plane_id=PLANE_ID,
    )
    assert key_gen == 1
    assert extracted == plane_key
    unsealed = unseal_op_frame(
        copy.deepcopy(sealed),
        {key_gen: extracted},
        expected_plane_id=PLANE_ID,
        expected_signer_did=DEVICE_A_DID,
    )
    assert unsealed["datoms"] == plaintext["datoms"]
    assert unsealed["actor"] == "nodeA"
    assert unsealed["seq"] == 51
    assert unsealed["auth"] == plaintext["auth"]

    cb, sb = make_node("nodeB")
    try:
        stats = receive(
            [copy.deepcopy(sealed)],
            sb.ingest,
            verify_envelope=verify_signed_frame,
            scope=SCOPE,
            unseal_op=lambda frame: unseal_op_frame(
                frame,
                {key_gen: extracted},
                expected_plane_id=PLANE_ID,
                expected_signer_did=DEVICE_A_DID,
            ),
            require_e2e=True,
        )
        assert stats == {"applied": 1, "dupes": 0, "refused": 0, "envelopes": 1}
        assert sb.view("e51")["title"] == "top-secret-datoms"
    finally:
        cb.close()


def _tampered_ct(frame):
    out = copy.deepcopy(frame)
    ct = out["e2e"]["ct"]
    out["e2e"]["ct"] = ("A" if ct[0] != "A" else "B") + ct[1:]
    return out


@pytest.mark.parametrize(
    "mutate",
    (
        _tampered_ct,
        lambda frame: dict(frame, ord=frame["ord"] + 1),
        lambda frame: dict(frame, plane_id="beta"),
        lambda frame: dict(frame, signer=HUB_DID),
    ),
    ids=("ciphertext", "ord-swap", "plane-swap", "signer-swap"),
)
def test_e2e_adversarial_mutation_fails_closed(mutate):
    plane_key = generate_plane_key()
    sealed = seal_op_frame(
        signed_plaintext_frame(),
        plane_key,
        plane_id=PLANE_ID,
        signer_did=DEVICE_A_DID,
    )
    with pytest.raises(CryptoError):
        unseal_op_frame(
            mutate(sealed),
            {1: plane_key},
            expected_plane_id=PLANE_ID,
            expected_signer_did=DEVICE_A_DID,
        )


def test_e2e_missing_key_generation_fails_closed():
    plane_key = generate_plane_key()
    sealed = seal_op_frame(
        signed_plaintext_frame(),
        plane_key,
        plane_id=PLANE_ID,
        signer_did=DEVICE_A_DID,
        key_gen=2,
    )
    with pytest.raises(CryptoError, match="missing_e2e_key"):
        unseal_op_frame(
            sealed,
            {1: plane_key},
            expected_plane_id=PLANE_ID,
            expected_signer_did=DEVICE_A_DID,
        )


def test_extract_plane_key_without_recipient_fails_closed():
    plane_key = generate_plane_key()
    bundles = build_keywrap_bundle(
        plane_key,
        [DEVICE_B_DID],
        plane_id=PLANE_ID,
    )
    with pytest.raises(CryptoError, match="missing_e2e_key"):
        extract_plane_key(bundles, HUB_SEED, expected_plane_id=PLANE_ID)


class RecordingIngest:
    def __init__(self):
        self.calls = []

    def __call__(self, actor, seq, hlc, datoms, *, op="assert", note=None):
        self.calls.append((actor, seq, hlc, list(datoms), op, note))
        return type("R", (), {"applied": len(datoms), "dupes": 0, "refused": 0})()


def test_require_e2e_refuses_plaintext_and_plaintext_stays_compatible(caplog):
    plaintext = signed_plaintext_frame()
    ingest = RecordingIngest()
    with caplog.at_level(logging.WARNING):
        stats = receive([plaintext], ingest, require_e2e=True)
    assert stats["refused"] == 1
    assert stats["applied"] == 0
    assert ingest.calls == []
    assert "unencrypted_e2e_plane" in caplog.text

    stats = receive([plaintext], ingest)
    assert stats["refused"] == 0
    assert stats["applied"] == 1
    assert len(ingest.calls) == 1
