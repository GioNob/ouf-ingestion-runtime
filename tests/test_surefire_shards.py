from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts/ci"))
from surefire_shards import selectors, shards


class ShardTests(unittest.TestCase):
    def check_partition(self, root, expected):
        parts = shards(root)
        self.assertEqual(len(parts), 4)
        self.assertTrue(all(parts))
        self.assertEqual(parts, shards(root))
        self.assertCountEqual([name for part in parts for name in part], expected)

    def test_module(self):
        root = ROOT / "src/test/java"
        files = {path for pattern in ("Test*.java", "*Test.java", "*Tests.java", "*TestCase.java")
                 for path in root.rglob(pattern) if "$" not in path.name}
        self.check_partition(root, [p.relative_to(root).as_posix()[:-5].replace("/", ".")
                                    for p in files])

    def test_workflow_selectors(self):
        parts = shards(ROOT / "src/test/java")
        owners = {}
        for index, part in enumerate(parts):
            groups = selectors(part)
            self.assertTrue(groups["standard"])
            self.assertCountEqual([name for group in groups.values() for name in group], part)
            for name in part:
                owners[name.rsplit(".", 1)[-1]] = index
        for row in (("PeriodicWorkersPostgresTest", "LotReadingTest", "CompiledSchemaTest", "VerticalCursorRuntimeTest"),
                    ("PeriodicWorkersPostgresTest", "CsvListNumberedTest", "CsvVersionVolumeTest", "LotVolumeTest")):
            self.assertEqual(len({owners[name] for name in row}), 4)
        for group, expected in (("slot", ["PeriodicSlotTest"]),
                                ("codelist", ["CodelistPostgresTest", "CodelistIndexReuseTest", "CodelistStorageTest"])):
            self.assertCountEqual([name.split(".")[-1] for part in parts for name in selectors(part)[group]], expected)

    def test_new_class_and_empty_shard(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("TestFirst", "OneTest", "ManyTests", "Helper", "SeparateIT", "One$InnerTest"):
                (root / f"{name}.java").touch()
            with self.assertRaises(ValueError):
                shards(root)
            (root / "LastTestCase.java").touch()
            expected = ["TestFirst", "OneTest", "ManyTests", "LastTestCase"]
            self.check_partition(root, expected)
            (root / "extra").mkdir()
            (root / "extra/OneTest.java").touch()
            self.check_partition(root, expected + ["extra.OneTest"])
