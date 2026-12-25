"""Cold-start snapshot bootstrap fast path tests."""
from __future__ import annotations

import logging
import tempfile
from pathlib import Path

import pytest
from agents_wire._keys import did_from_secret

try:
    from agents_store import Change, connect
    from agents_store.code_hash import code_hash_for_impl_ref
    from agents_store.grant import grant
    from agents_store.ingest import ops_since as store_ops_since
    from agents_store.store import Store
    STORE_AVAILABLE = True
except ModuleNotFoundError:
    STORE_AVAILABLE = False

from agents_sync.opdist import PeerBook, apply_snapshot_frame, build_snapshot_frame, deliver

_IMPL = "agents_store.wrappers.markdown.MarkdownWrapper"
_CODE_HASH = code_hash_for_impl_ref(_IMPL) if STORE_AVAILABLE else ""
_ATTRS = ("title", "status")
REQUIRES_STORE = pytest.mark.skipif(not STORE_AVAILABLE, reason="agents-store is not installed")
SEED = bytes(range(32))
SIGNER_DID = did_from_secret(SEED)


def make_ops(count, start=1, actor=None):
    return [{
        "tx": tx,
        "origin_actor": actor,
        "origin_seq": tx,
        "hlc": f"00000000000{tx:02d}.00000.nodeA",
        "op": "assert",
        "note": None,
        "datoms": [{"e": f"e{tx}", "a": "title", "v": f"v{tx}", "added": True}],
    } for tx in range(start, start + count)]


def fake_snapshot_frame(head, *, plane="workspace", plane_id="ws-alpha"):
    kind = "ws:snapshot" if plane == "workspace" else "user:snapshot"
    return {
        "kind": kind,
        "envelope": {
            "plane": plane,
            "plane_id": plane_id,
            "floor_ord": 0,
            "head_ord": head,
        },
        "datoms": [],
        "plane": plane,
        "plane_id": plane_id,
    }


def tail_for(ops, *, page_size=None, calls=None):
    def tail(since, **_kwargs):
        if calls is not None:
            calls.append(since)
        rows = [op for op in ops if op["tx"] > since]
        if page_size is not None:
            rows = rows[:page_size]
        return rows
    return tail


@pytest.mark.parametrize(
    ("plane", "plane_id", "kind"),
    (
        ("workspace", "ws-alpha", "ws:snapshot"),
        ("user", "user-alpha", "user:snapshot"),
    ),
)
def test_cold_start_threshold_sends_one_snapshot_frame(plane, plane_id, kind):
    ops = make_ops(7)
    frame = fake_snapshot_frame(7, plane=plane, plane_id=plane_id)
    builder_calls = []
    tail_calls = []

    def snapshot_builder(*, peer, cursor, floor):
        builder_calls.append((peer, cursor, floor))
        return frame

    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        sent = []
        result = deliver(
            tail_for(ops, page_size=2, calls=tail_calls),
            book,
            "peerB",
            "nodeA",
            sent.append,
            limit=4,
            snapshot_builder=snapshot_builder,
            cold_snapshot_threshold=3,
        )

        assert result == 7
        assert builder_calls == [("peerB", 0, 0)]
        assert len(sent) == 1
        assert sent[0] is frame
        assert sent[0]["kind"] == kind
        assert "envelopes" not in sent[0]
        assert book.acked("peerB") == 0
        # The probe fires as soon as the third op is scanned; it does not
        # drain the whole seven-op tail before choosing the snapshot lane.
        assert tail_calls == [0, 2]


def test_cold_start_below_threshold_sends_normal_op_batch():
    ops = make_ops(2)

    def forbidden_builder():  # pragma: no cover - must never run
        raise AssertionError("snapshot builder must not run below threshold")

    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        sent = []
        result = deliver(
            tail_for(ops),
            book,
            "peerB",
            "nodeA",
            sent.append,
            snapshot_builder=forbidden_builder,
            cold_snapshot_threshold=3,
        )

        assert result == 2
        assert len(sent) == 1
        assert sent[0]["batch_cursor"] == 2
        assert [env["seq"] for env in sent[0]["envelopes"]] == [1, 2]
        assert book.acked("peerB") == 0


def test_warm_cursor_never_uses_cold_snapshot():
    ops = make_ops(5)

    def forbidden_builder():  # pragma: no cover - must never run
        raise AssertionError("cold snapshot must not run for since > 0")

    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        book.ack("peerB", 2)
        sent = []
        result = deliver(
            tail_for(ops),
            book,
            "peerB",
            "nodeA",
            sent.append,
            snapshot_builder=forbidden_builder,
            cold_snapshot_threshold=1,
        )

        assert result == 5
        assert len(sent) == 1
        assert [env["seq"] for env in sent[0]["envelopes"]] == [3, 4, 5]


def test_warm_cursor_compaction_floor_still_uses_snapshot_recovery():
    class ResyncRequiredForTest(Exception):
        def __init__(self):
            super().__init__("cursor behind floor")
            self.cursor = 2
            self.floor = 4

    frame = fake_snapshot_frame(8)
    builder_calls = []

    def broken_tail(_since):
        raise ResyncRequiredForTest()

    def snapshot_builder(*, peer, cursor, floor):
        builder_calls.append((peer, cursor, floor))
        return frame

    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        book.ack("peerB", 2)
        sent = []
        result = deliver(
            broken_tail,
            book,
            "peerB",
            "nodeA",
            sent.append,
            snapshot_builder=snapshot_builder,
            cold_snapshot_threshold=1,
        )

        assert result == 8
        assert builder_calls == [("peerB", 2, 4)]
        assert sent == [frame]
        assert book.acked("peerB") == 2


def test_none_threshold_preserves_legacy_batch_behavior():
    ops = make_ops(4)

    def forbidden_builder():  # pragma: no cover - must never run
        raise AssertionError("snapshot builder must not run with threshold=None")

    sent_explicit = []
    sent_legacy = []
    with tempfile.TemporaryDirectory() as td:
        book_explicit = PeerBook(Path(td) / "explicit.json")
        book_legacy = PeerBook(Path(td) / "legacy.json")
        result_explicit = deliver(
            tail_for(ops), book_explicit, "peerB", "nodeA", sent_explicit.append,
            snapshot_builder=forbidden_builder, cold_snapshot_threshold=None,
        )
        result_legacy = deliver(
            tail_for(ops), book_legacy, "peerB", "nodeA", sent_legacy.append,
        )

        assert result_explicit == result_legacy == 4
        assert sent_explicit == sent_legacy
        assert len(sent_explicit) == 1
        assert len(sent_explicit[0]["envelopes"]) == 4


@pytest.mark.parametrize("failure", ("none", "notimplemented", "typeerror"))
def test_builder_unavailable_falls_back_to_op_replay(failure, caplog):
    ops = make_ops(3)

    def snapshot_builder():
        if failure == "none":
            return None
        if failure == "notimplemented":
            raise NotImplementedError("export_snapshot unavailable")
        raise TypeError("store must expose export_snapshot(...)")

    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        sent = []
        with caplog.at_level(logging.WARNING, logger="agents_sync.opdist"):
            result = deliver(
                tail_for(ops),
                book,
                "peerB",
                "nodeA",
                sent.append,
                snapshot_builder=snapshot_builder,
                cold_snapshot_threshold=2,
            )

        assert result == 3
        assert len(sent) == 1
        assert sent[0]["batch_cursor"] == 3
        assert [env["seq"] for env in sent[0]["envelopes"]] == [1, 2, 3]
        assert "falling back to op replay" in caplog.text


def test_zero_threshold_uses_snapshot_when_at_least_one_op_exists():
    frame = fake_snapshot_frame(1)

    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        sent = []
        result = deliver(
            tail_for(make_ops(1)),
            book,
            "peerB",
            "nodeA",
            sent.append,
            snapshot_builder=lambda: frame,
            cold_snapshot_threshold=0,
        )

        assert result == 1
        assert sent == [frame]


def test_zero_threshold_empty_tail_stays_on_op_replay_path():
    def forbidden_builder():  # pragma: no cover - must never run
        raise AssertionError("empty tail has no history worth snapshotting")

    with tempfile.TemporaryDirectory() as td:
        book = PeerBook(Path(td) / "sync_peers.json")
        sent = []
        result = deliver(
            tail_for([]),
            book,
            "peerB",
            "nodeA",
            sent.append,
            snapshot_builder=forbidden_builder,
            cold_snapshot_threshold=0,
        )

        assert result == 0
        assert sent == []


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


def write_ops(store, count):
    entities = []
    for ordinal in range(1, count + 1):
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


@REQUIRES_STORE
@pytest.mark.parametrize(
    ("plane", "plane_id", "kind"),
    (
        ("workspace", "ws-alpha", "ws:snapshot"),
        ("user", "user-alpha", "user:snapshot"),
    ),
)
def test_empty_store_snapshot_frame_installs_without_error(plane, plane_id, kind):
    ca, sa = make_node("nodeA")
    cb, sb = make_node("nodeB")
    try:
        frame = build_snapshot_frame(
            sa,
            SEED,
            plane=plane,
            plane_id=plane_id,
            origin_host_id="nodeA",
            issued_at=1000,
        )
        assert frame["kind"] == kind
        assert frame["envelope"]["floor_ord"] == 0
        assert frame["envelope"]["head_ord"] == 0
        assert frame["datoms"] == []

        with tempfile.TemporaryDirectory() as td:
            book = PeerBook(Path(td) / "sync_peers.json")
            result = apply_snapshot_frame(
                sb,
                frame,
                trusted_signers={SIGNER_DID},
                expected_plane=plane,
                expected_plane_id=plane_id,
                peer_book=book,
                peer_id="peerB",
            )
            assert result["datoms_installed"] == 0
            assert result["head_ord"] == 0
            assert result["peer_cursor"] == 0
            assert book.acked("peerB") == 0
    finally:
        ca.close()
        cb.close()


@REQUIRES_STORE
def test_cold_snapshot_roundtrip_installs_state_and_next_deliver_has_no_duplicates():
    ca, sa = make_node("nodeA")
    cb, sb = make_node("nodeB")
    try:
        write_ops(sa, 5)
        frame = build_snapshot_frame(
            sa,
            SEED,
            plane="workspace",
            plane_id="ws-alpha",
            origin_host_id="nodeA",
            issued_at=1000,
        )

        def tail(since, **_kwargs):
            return store_ops_since(ca, since)

        with tempfile.TemporaryDirectory() as td:
            book = PeerBook(Path(td) / "sync_peers.json")
            sent = []
            result = deliver(
                tail,
                book,
                "peerB",
                "nodeA",
                sent.append,
                limit=2,
                snapshot_builder=lambda **_kwargs: frame,
                cold_snapshot_threshold=2,
            )
            assert result == 5
            assert sent == [frame]
            assert book.acked("peerB") == 0

            install = apply_snapshot_frame(
                sb,
                sent[0],
                trusted_signers={SIGNER_DID},
                expected_plane="workspace",
                expected_plane_id="ws-alpha",
                peer_book=book,
                peer_id="peerB",
            )
            assert install["head_ord"] == 5
            assert install["peer_cursor"] == 5
            assert book.acked("peerB") == 5
            assert live_rows(cb) == live_rows(ca)

            second_send = []
            next_cursor = deliver(
                tail,
                book,
                "peerB",
                "nodeA",
                second_send.append,
                limit=2,
                snapshot_builder=lambda **_kwargs: frame,
                cold_snapshot_threshold=2,
            )
            assert next_cursor == 5
            assert second_send == []
    finally:
        ca.close()
        cb.close()
