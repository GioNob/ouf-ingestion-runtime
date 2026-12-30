"""Print one comma-separated Maven -Dtest selector for this module."""
import argparse
from pathlib import Path


PACKAGE = "it.comune.trieste.ouf.ingestion."

# Keep the high-volume suites apart even when new classes change alphabetical order.
# PeriodicWorkersPostgresTest includes hundredThousandRowsThroughPostgres.
FIXTURES = {
    "codelist": ("CodelistPostgresTest", "CodelistIndexReuseTest", "CodelistStorageTest"),
    "slot": ("PeriodicSlotTest",),
}
SEEDS = (
    ("PeriodicWorkersPostgresTest",),
    ("LotReadingTest", "CsvListNumberedTest", "ManagedRepeatabilityRuntimeTest", *FIXTURES["codelist"]),
    ("CompiledSchemaTest", "CsvVersionVolumeTest", "CsvDispatchTest", *FIXTURES["slot"]),
    ("VerticalCursorRuntimeTest", "LotVolumeTest", "LotBulkRuntimeTest"),
)

def shards(root):
    classes = sorted(
        ".".join(path.relative_to(root).with_suffix("").parts)
        for path in root.rglob("*.java")
        if "$" not in path.name and (
            path.stem.startswith("Test") or path.stem.endswith(("Test", "Tests", "TestCase"))
        )
    )
    parts = [[PACKAGE + name for name in seed if PACKAGE + name in classes] for seed in SEEDS]
    assigned = {name for part in parts for name in part}
    for name in classes:
        if name not in assigned:
            min(parts, key=len).append(name)
    assigned = [name for part in parts for name in part]
    if not all(parts) or sorted(assigned) != classes or len(set(assigned)) != len(classes):
        raise ValueError("Expected four nonempty shards covering each test class exactly once")
    return parts


def selectors(part):
    groups = {"standard": [], "codelist": [], "slot": []}
    fixtures = {PACKAGE + name: group for group, names in FIXTURES.items() for name in names}
    for name in part:
        groups[fixtures.get(name, "standard")].append(name)
    return groups


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("part", type=int, choices=range(1, 5))
    parser.add_argument("--outputs", action="store_true", help="Print separate GitHub step outputs per fixture")
    args = parser.parse_args()
    part = shards(Path("src/test/java"))[args.part - 1]
    if args.outputs:
        for group, names in selectors(part).items():
            print(f"{group}={','.join(names)}")
    else:
        print(",".join(part))
