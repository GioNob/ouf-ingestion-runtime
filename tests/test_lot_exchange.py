"""Synthetic frozen owner vectors only. No transport and no site."""
import hashlib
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
        cls.vector = read(RESOURCES / "exchange34.json")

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
