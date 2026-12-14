"""Require fresh Surefire evidence from the module's clean verify."""

import xml.etree.ElementTree as ET
from pathlib import Path


SUITE = "it.comune.trieste.ouf.ingestion.IngestionEmptyStartTest"
REPORT = Path("target/surefire-reports") / f"TEST-{SUITE}.xml"
# One test keeps the same isolated database across both Spring contexts.
METHOD = "emptyPostgresThenRestartWithPendingDelivery"
# Surefire can include the JUnit-injected parameter in the method name.
CASE_NAMES = {
    METHOD,
    METHOD + "()",
    METHOD + "(CapturedOutput)",
    METHOD + "(org.springframework.boot.test.system.CapturedOutput)",
}


def verify(report):
    suite = ET.parse(report).getroot()
    if suite.tag != "testsuite" or suite.get("name") != SUITE:
        raise ValueError("unexpected Surefire suite")
    cases = suite.findall("testcase")
    if suite.get("tests") != str(len(cases)):
        raise ValueError("inconsistent Surefire test count")
    if any(suite.get(key) != "0" for key in ("skipped", "errors", "failures")):
        raise ValueError("expected zero skips, errors and failures")
    if any(child.tag in {"skipped", "error", "failure", "flakyFailure", "flakyError"}
           for case in cases for child in case):
        raise ValueError("found an unsuccessful test case")
    matches = [case for case in cases if case.get("classname") == SUITE and case.get("name") in CASE_NAMES]
    if len(matches) != 1:
        raise ValueError(f"expected exactly one execution of {METHOD}")
    return len(cases)


if __name__ == "__main__":
    try:
        count = verify(REPORT)
    except (OSError, ET.ParseError, ValueError) as error:
        raise SystemExit(f"{SUITE}: {error}") from None
    print(f"{SUITE}: {count} passed, 0 skipped, 0 errors, 0 failures. {METHOD} passed.")
