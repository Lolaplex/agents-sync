"""D3 op-frame signing: pack/deliver signing, receive verify gate."""
import unittest

from agents_sync.opdist import (
    BoundedSeen,
    PeerBook,
    deliver,
    pack_ops,
    receive,
)

SIGNER = "did:key:z" + "a" * 32
SIG = "A" * 86
HLC = "0000000000001.00000.nodeA"


def make_ops(n, start=1, actor=None, signer=None, sig=None):
    ops = []
    for i in range(start, start + n):
        op = {
            "tx": i,
            "origin_actor": actor,
            "origin_seq": i,
            "hlc": f"00000000000{i:02d}.00000.nodeA",
            "op": "assert",
            "note": None,
            "datoms": [{"e": f"e{i}", "a": "title", "v": f"v{i}", "added": True}],
        }
        if signer is not None:
            op["origin_signer"] = signer
            op["origin_sig"] = sig
        ops.append(op)
    return ops


class FakeIngest:
    def __init__(self):
        self.calls = []
        self.kwargs = []

    def __call__(self, actor, seq, hlc, datoms, *, op="assert", note=None,
                 origin_signer=None, origin_sig=None):
        self.calls.append((actor, seq, hlc, datoms))
        self.kwargs.append({"op": op, "note": note,
                            "origin_signer": origin_signer, "origin_sig": origin_sig})
        return type("R", (), {"applied": len(datoms), "dupes": 0, "refused": 0})()


def legacy_ingest(actor, seq, hlc, datoms, *, op="assert", note=None):
    """Legacy 6-arg stub: no signer kwargs at all."""
    legacy_ingest.calls.append((actor, seq))
    return type("R", (), {"applied": len(datoms), "dupes": 0, "refused": 0})()


legacy_ingest.calls = []


class TestPackSigning(unittest.TestCase):
    def test_unsigned_ops_are_unsigned_without_signer(self):
        envs = pack_ops(make_ops(1), "nodeA")
        self.assertNotIn("auth", envs[0])

    def test_sign_envelope_signs_unsigned_local_ops(self):
        seen_args = []

        def sign(env, scope):
            seen_args.append((dict(env), scope))
            return {"signer": SIGNER, "sig": SIG}

        envs = pack_ops(make_ops(1), "nodeA", sign_envelope=sign, scope="ws:alpha")
        self.assertEqual(envs[0]["auth"], {"v": 1, "signer": SIGNER, "sig": SIG})
        self.assertEqual(seen_args[0][1], "ws:alpha")
        # the signer saw the UNSIGNED core envelope
        self.assertNotIn("auth", seen_args[0][0])

    def test_signed_remote_op_is_never_resigned(self):
        calls = []

        def sign(env, scope):  # must not even be consulted
            calls.append(1)
            return {"signer": "did:key:z" + "b" * 32, "sig": "B" * 86}

        envs = pack_ops(make_ops(1, signer=SIGNER, sig=SIG), "nodeA",
                        sign_envelope=sign, scope="ws:alpha")
        self.assertEqual(calls, [])
        self.assertEqual(envs[0]["auth"], {"v": 1, "signer": SIGNER, "sig": SIG})

    def test_non_dict_signer_answer_leaves_envelope_unsigned(self):
        envs = pack_ops(make_ops(1), "nodeA",
                        sign_envelope=lambda env, scope: None, scope="ws:a")
        self.assertNotIn("auth", envs[0])


class TestDeliverSigning(unittest.TestCase):
    def test_deliver_threads_sign_envelope_and_scope(self):
        import tempfile
        from pathlib import Path

        scopes = []

        def sign(env, scope):
            scopes.append(scope)
            return {"signer": SIGNER, "sig": SIG}

        sent = []
        with tempfile.TemporaryDirectory() as td:
            book = PeerBook(Path(td) / "peers.json")

            def ops_since(scan, **kw):
                if scan:
                    return []
                return make_ops(1)

            deliver(ops_since, book, "peer1", "nodeA", sent.append,
                    ws="alpha", sign_envelope=sign)
        self.assertEqual(len(sent), 1)
        env = sent[0]["envelopes"][0]
        self.assertEqual(env["auth"]["signer"], SIGNER)
        self.assertEqual(scopes, ["ws:alpha"])

    def test_deliver_explicit_scope_wins_over_ws_derivation(self):
        scopes = []

        def sign(env, scope):
            scopes.append(scope)
            return {"signer": SIGNER, "sig": SIG}

        sent = []
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as td:
            book = PeerBook(Path(td) / "peers.json")
            deliver(lambda scan, **kw: make_ops(1) if not scan else [],
                    book, "peer1", "nodeA", sent.append,
                    ws="alpha", sign_envelope=sign, scope="user:u1")
        self.assertEqual(scopes, ["user:u1"])


class TestReceiveVerifyGate(unittest.TestCase):
    def signed_env(self, signer=SIGNER, sig=SIG):
        return pack_ops(make_ops(1, signer=signer, sig=sig), "nodeA")[0]

    def test_verify_envelope_false_refuses_without_ingest_or_seen(self):
        ingest = FakeIngest()
        seen = BoundedSeen()
        env = self.signed_env()
        stats = receive([env], ingest, seen=seen,
                        verify_envelope=lambda v, s: False, scope="ws:alpha")
        self.assertEqual(stats["refused"], 1)
        self.assertEqual(ingest.calls, [])
        self.assertNotIn(f"{env['actor']}:{env['seq']}", seen)

    def test_verify_envelope_exception_refuses(self):
        ingest = FakeIngest()

        def boom(v, s):
            raise RuntimeError("key lookup blew up")

        stats = receive([self.signed_env()], ingest, verify_envelope=boom)
        self.assertEqual(stats["refused"], 1)
        self.assertEqual(ingest.calls, [])

    def test_verify_envelope_receives_validated_envelope_and_scope(self):
        ingest = FakeIngest()
        seen_args = []

        def verify(v, s):
            seen_args.append((v, s))
            return True

        receive([self.signed_env()], ingest,
                verify_envelope=verify, scope="ws:alpha")
        self.assertEqual(len(ingest.calls), 1)
        validated, scope = seen_args[0]
        self.assertEqual(scope, "ws:alpha")
        self.assertIn("auth", validated)

    def test_auth_forwarded_to_ingest_as_origin_signer_sig(self):
        ingest = FakeIngest()
        receive([self.signed_env()], ingest)
        self.assertEqual(ingest.kwargs[0]["origin_signer"], SIGNER)
        self.assertEqual(ingest.kwargs[0]["origin_sig"], SIG)

    def test_legacy_ingest_stub_still_works_with_signed_frames(self):
        legacy_ingest.calls.clear()
        stats = receive([self.signed_env()], legacy_ingest)
        self.assertEqual(stats["applied"], 1)
        self.assertEqual(len(legacy_ingest.calls), 1)

    def test_unsigned_frame_forwards_no_signer_kwargs(self):
        ingest = FakeIngest()
        receive(pack_ops(make_ops(1), "nodeA"), ingest)
        self.assertIsNone(ingest.kwargs[0]["origin_signer"])
        self.assertIsNone(ingest.kwargs[0]["origin_sig"])

    def test_strict_validation_refusals(self):
        ingest = FakeIngest()
        good = pack_ops(make_ops(1, start=1), "nodeA")

        def mutated(tx, **changes):
            env = pack_ops(make_ops(1, start=tx), "nodeA")[0]
            env.update(changes)
            return env

        unknown_key = mutated(2, extra="nope")
        bool_added = mutated(3, datoms=[{"e": "e", "a": "a", "v": "v", "added": 1}])
        bad_auth = mutated(4)
        bad_auth["auth"] = {"v": 1, "signer": "not-a-did", "sig": SIG}
        null_auth = mutated(5)
        null_auth["auth"] = None
        stats = receive(good + [unknown_key, bool_added, bad_auth, null_auth], ingest)
        self.assertEqual(len(ingest.calls), 1)
        self.assertEqual(stats["refused"], 4)


if __name__ == "__main__":
    unittest.main()


class TestReceiveEventsAuthFallback(unittest.TestCase):
    def test_signed_events_envelope_with_bad_row_keeps_auth_for_verify(self):
        """A signed v2 envelope carrying 1 valid + 1 malformed event row
        must present its auth intact to verify_envelope — the row-level
        fallback path must not strip the signature before verification —
        and the valid sibling still applies while only the bad row refuses."""
        from agents_sync.opdist import receive_events

        good_row = {
            "session": "s1", "type": "note", "ts": "2024-01-01T00:00:00Z",
            "sync_scope": "workspace", "origin_class": "first_party",
            "event_id": "evt-1",
        }
        bad_row = {
            "session": "", "type": "note", "ts": "2024-01-01T00:00:00Z",
            "sync_scope": "workspace", "origin_class": "first_party",
            "event_id": "evt-2",
        }
        env = {
            "v": 2, "actor": "nodeA", "seq": 3,
            "hlc": "0000000000001.00000.nodeA",
            "op": "events", "note": None,
            "events": [good_row, bad_row],
        }
        # hand-attached rather than attach_auth: a correct signer never signs
        # a row ITS validator rejects — this models the schema-skew case,
        # where the sender's older rules accepted a row our stricter local
        # validation refuses. The signature is over the exact wire bytes
        # either way; what matters here is the fallback plumbing.
        env["auth"] = {"v": 1, "signer": SIGNER, "sig": SIG}

        seen_verify = []

        def verify(validated, scope):
            seen_verify.append((dict(validated), scope))
            return True

        applied_rows = []

        def ingest_event(row):
            applied_rows.append(row)
            return True

        stats = receive_events([env], ingest_event,
                               verify_envelope=verify, scope="ws:alpha")
        # auth survived the row-level fallback into verify_envelope
        self.assertEqual(len(seen_verify), 1)
        validated, scope = seen_verify[0]
        self.assertEqual(scope, "ws:alpha")
        self.assertEqual(validated.get("auth"),
                         {"v": 1, "signer": SIGNER, "sig": SIG})
        # exactly the valid sibling applied; only the bad row refused
        self.assertEqual(len(applied_rows), 1)
        self.assertEqual(applied_rows[0]["event_id"], "evt-1")
        self.assertEqual(stats["refused"], 1)
        self.assertEqual(stats["events"], 1)
