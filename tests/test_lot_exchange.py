"""Synthetic frozen owner vectors only. No transport and no site."""
import hashlib
import os
import base64
import json
from pathlib import Path
import unittest

RESOURCES = Path(__file__).resolve().parents[1] / "src" / "test" / "resources"


def read(path):
    def unique(pairs):
        if len(dict(pairs)) != len(pairs):
            raise ValueError("duplicate key")
        return dict(pairs)
    return json.loads(path.read_bytes(), object_pairs_hook=unique)


def h(value):
    def ordered(item):
        if isinstance(item, dict):
            return {k: ordered(item[k]) for k in sorted(item, key=lambda x: x.encode("utf-16be"))}
        if isinstance(item, list):
            return list(map(ordered, item))
        if isinstance(item, float) or isinstance(item, int) and abs(item) >= 2**53:
            raise ValueError("unsafe number")
        return item
    wire = json.dumps(ordered(value), ensure_ascii=False, separators=(",", ":")).encode()
    return "sha256:" + hashlib.sha256(wire).hexdigest()


PINS = {
    "withdrawals": "sha256:1763b960c939ae2fc01bcea5a45b1cde2422a2d0e189a84b3f1e053ab3a12aa6",
    "lot-control": "sha256:edae37df0bc824bedebcb1478cc7983f3d3c16e5093015903e6abeee8178e9e1",
    "row-model-exchange": "sha256:f440f6ce332e1e01ef1e725a4210518ddba0c3c17d5b1df54456fe500666267d",
    "ths-api": "sha256:7fd05c34cdbbe375b432066819929259581ceee7ad6c3368e6691ddde58acbe6",
}


class LotExchange(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base = RESOURCES / "ondata2"
        pins = read(base / "impronte.json")
        if len(pins) != 51:
            raise AssertionError("manifest")
        for key, expected in pins.items():
            path = base / key
            if not path.exists():
                path = RESOURCES.parents[1] / "main" / "resources" / "ondata2" / key
            if h(read(path)) != expected:
                raise AssertionError(key)
        root = Path(os.environ.get("OUF_EXCHANGE_VECTORS", RESOURCES / "exchange42"))
        cls.exchange = {}
        for name, pin in PINS.items():
            value = read(root / (name + ".json"))
            if h(value) != pin:
                raise AssertionError(name)
            cls.exchange[name] = value
        cls.vector = read(RESOURCES / "exchange34.json")

    def test_periodic_c8_three_requests_one_initial_receipt(self):
        preflight = read(RESOURCES / "periodic-preflight-c8.json")
        slots = read(RESOURCES / "periodic-slot-c8.json")["slots"]
        assent = read(RESOURCES / "periodic-assent-c8.json")
        first, pins = assent["first"], assent["pins"]
        self.assertEqual(h(preflight["P"]), preflight["preflightHash"])
        self.assertEqual(slots[0]["request"], first["request"])
        # Independent pins from C8, including the predecessor head in each request.
        requests = [
            "e7fb68611ab615e25ef437645fdec3a5a717c9ecab44e796fe12da7291a3f9eb",
            "e48e25e4f5bb2f52d8be46257cac88c10c69d2f9f5bbf6cb35c1276257147cb2",
            "493ed4b075af848f0ffd2879f65c2757acd8e4d89ed8051c173152f5867e441a",
        ]
        self.assertEqual(len(slots), 3)
        previous = first["request"]["base"]
        runs = set()
        for i, name in enumerate(("first", "second", "third"), 1):
            slot = slots[i-1]
            req = slot["request"]
            lot = req["lot"]
            self.assertEqual(h(req), "sha256:" + requests[i-1])
            self.assertEqual(h(req), slot["requestHash"])
            self.assertEqual(previous, req["base"])
            self.assertEqual(h({"lot": lot}), req["commandHash"])
            self.assertEqual((i, i), (lot["sequenceNo"], req["snapshotGeneration"]))
            runs.add(lot["ingestionRunId"])
            grant = {**first["grant"], **req}
            self.assertEqual(grant, {**grant, **preflight["P"]})
            self.assertEqual(h(grant), pins[name + ".grant"])
            for producer in ("O", "A"):
                decision = {**first[producer], "grantHash": h(grant)}
                self.assertEqual(h(decision), pins[name + "." + producer])
            outcome = h("outcome-" + str(i))
            previous = {**previous, "lotId": lot["lotId"], "ingestionRunId": lot["ingestionRunId"],
                        "sequenceNo": i, "outcomeHash": outcome, "visibleHash": h(["visible", outcome])}
            self.assertEqual(h(previous), pins[name + ".result"])
        self.assertEqual(len(runs), 3)
        self.assertEqual(h(assent["deny"]), pins["deny"])
        self.assertEqual(assent["deny"]["grantHash"], pins["third.grant"])
        self.assertIs(assent["deny"]["allowed"], False)
        self.assertEqual(h(assent["receipt"]), pins["receipt"])
        self.assertEqual(assent["receipt"]["runId"], first["request"]["lot"]["ingestionRunId"])
        self.assertEqual(assent["receipt"]["confirmedCheckpointRef"], "api-position:" + req["scopeId"] + "/2")

    def test_reference_inventory(self):
        for version, count in (("ondata1", 8), ("ondata2", 10)):
            base = RESOURCES / version
            cases = list((base / "casi-riferimento").glob("*.json"))
            self.assertEqual(len(cases), count)
            for path in cases:
                case = read(path)
                self.assertIn("mapping", case["expected"])
                self.assertIn("proposal", case["input"])
            examples = base / "esempi"
            reasons = read(examples / "motivi.json")
            self.assertEqual(set(reasons), {p.name for p in examples.glob("no-*.json")})
            for name, why in reasons.items():
                self.assertTrue(why.get("error") or why.get("reason"), name)
                self.assertTrue(read(examples / name))

    def test_occurrences(self):
        for kind in ("child", "csv"):
            v = self.vector[kind]
            row = h([v[k] for k in ("lot", "unitProfileRef", "group", "ordinal")])
            self.assertEqual(row, v["row"])
            self.assertEqual(h([row, v["node"], v["step"], v["indices"]]), v["id"])
            self.assertNotEqual(h([row, v["node"], v["step"], [1]]), v["id"])
        self.assertEqual(self.vector["raw"]["contentHash"], h({"sigla": "M01", "lista": "A", "voce": "X"}))

    def test_withdrawals(self):
        first, second = self.vector["withdrawals"]
        self.assertEqual(first["event"]["sourceId"], second["event"]["sourceId"])
        self.assertNotEqual(first["event"]["bundleRef"], second["event"]["bundleRef"])
        self.assertGreater(first["event"]["version"], second["event"]["version"])
        for i, sample in enumerate((first, second), 1):
            event = sample["event"]
            self.assertEqual(event["sequence"], i)
            digest = h(event)
            self.assertEqual(sample["ack"], dict(eventId=event["eventId"], bodyHash=digest,
                                                 receiptRef="ingestion:" + digest[7:], duplicate=False))
            self.assertNotEqual(digest, h(dict(event, sourceId="other")))

    def test_decision_streams_and_archive(self):
        w = self.exchange["withdrawals"]
        check = w["ingestionCheck"]
        grant = check["grant"]
        self.assertEqual(h(grant["scope"])[7:], check["scopeHash"])
        for index, answer in enumerate(check["answers"]):
            e = w["decisions"][index]["body"]
            local = grant["events"][answer["producer"]][-1]
            self.assertEqual((e["sequence"], e["authorityVersion"]), (local["sequence"], local["version"]))
            self.assertEqual((answer["sequence"], answer["version"]), (local["sequence"], local["version"]))
            self.assertEqual(answer["grantHash"], h(grant))
            self.assertNotEqual(e["version"], local["version"])
        for i, reader in ((1, "INGESTION_RUNTIME"), (2, "UDP")):
            e = w["decisions"][i]["body"]
            self.assertEqual(json.loads(e["scope"]), ["MAPPING_READ", e["bundleRef"], w["readerByRecipient"][reader]])
        for item in w["withdrawals"] + w["decisions"]:
            self.assertEqual(h(item["body"]), item["bodyHash"])
        candidate = json.loads(json.dumps(self.exchange["ths-api"]))
        del candidate["evidence"]["attestations"]
        pins = self.exchange["row-model-exchange"]["preflight"]
        self.assertEqual(h(candidate), pins["candidateHash"])
        self.assertEqual(h(candidate["evidence"]), pins["evidenceHash"])
        self.assertNotIn("adapterProfileRef", candidate["publication"]["extractionProfile"]["runtime"]["execution"])

    def test_raw_pack_and_file(self):
        lot = self.exchange["lot-control"]
        raw = lot["raw"]
        proof = raw["packProof"]
        digest = lambda b: "sha256:" + hashlib.sha256(b).hexdigest()
        self.assertEqual(raw["headers"]["Idempotency-Key"], raw["request"]["idempotencyKey"])
        self.assertEqual(raw["headers"]["X-OUF-Lake-Receipt"], "ouf.raw-receipt.v2")
        self.assertEqual(len(raw["withoutHeader"]), 3)
        self.assertEqual(h(raw["request"]), raw["requestHash"])
        pack = base64.b64decode(proof["packBase64"], validate=True)
        a = proof["offset"]
        b = a + proof["length"]

        def verified(data):
            return (len(data) == proof["packSize"] and digest(data) == proof["packHash"]
                    and 0 <= a < b <= len(data)
                    and digest(data[a:b]) == proof["segmentHash"] == raw["compacted"]["contentHash"]
                    and data[a:b] == base64.b64decode(raw["request"]["contentBase64"], validate=True))

        self.assertTrue(verified(pack))
        for i in [0, a, b - 1, len(pack) - 1]:
            self.assertFalse(verified(pack[:i] + bytes([pack[i] ^ 1]) + pack[i+1:]))
        self.assertEqual(digest(lot["csvUtf8"].encode()), lot["csvHeaders"]["X-OUF-File-Hash"])
        self.assertEqual(list(map(h, lot["csvInclude"])), lot["asset"]["rowHashes"])

    def test_pending_occurrences(self):
        lot = self.exchange["lot-control"]
        api = lot["handoff"]["body"]
        resolution = lot["resolution"]
        for branch in resolution["branches"]:
            status = branch["response"]
            self.assertEqual(status["handoff_id"], api["item"]["handoffId"])
            self.assertEqual(status["ingestion_run_id"], api["lot"]["ingestionRunId"])
            self.assertEqual(status["source_id"], api["lot"]["scope"]["sourceId"])
            for c in status["conclusions"]:
                self.assertEqual(c["itemSha256"], api["payload"]["apiObservation"]["itemSha256"])
                self.assertEqual(c["occurrenceRef"], f"api-page:{resolution['scopeId']}/1/0")
            self.assertEqual(sum(c["disposition"] != "RETRY_AUTHORIZED" for c in status["conclusions"]),
                             int(branch["terminal"]))
        self.assertFalse(resolution["branches"][1]["checkpointWhileHeld"])
