from pathlib import Path
import runpy
import tempfile
import unittest
import xml.etree.ElementTree as ET


gate = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/ci/verify-empty-start.py"))
SUITE = "it.comune.trieste.ouf.ingestion.IngestionEmptyStartTest"
METHOD = "emptyPostgresThenRestartWithPendingDelivery"


class EmptyStartReportTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "report.xml"
        self.suite = ET.Element("testsuite", name=SUITE, tests="2", skipped="0", errors="0", failures="0")
        ET.SubElement(self.suite, "testcase", classname=SUITE, name="offline")
        self.case = ET.SubElement(self.suite, "testcase", classname=SUITE, name=METHOD)

    def verify(self):
        ET.ElementTree(self.suite).write(self.path)
        return gate["verify"](self.path)

    def test_passes_with_or_without_injected_parameter(self):
        for suffix in ("", "()", "(CapturedOutput)", "(org.springframework.boot.test.system.CapturedOutput)"):
            with self.subTest(suffix=suffix):
                self.case.set("name", METHOD + suffix)
                self.assertEqual(self.verify(), 2)

    def test_missing_or_malformed_report(self):
        with self.assertRaises(FileNotFoundError):
            gate["verify"](self.path)
        self.path.write_text("<testsuite>")
        with self.assertRaises(ET.ParseError):
            gate["verify"](self.path)

    def test_other_green_tests_do_not_replace_the_database_test(self):
        self.case.set("name", METHOD + "Offline")
        with self.assertRaises(ValueError):
            self.verify()
        self.suite.remove(self.case)
        self.suite.set("tests", "1")
        with self.assertRaises(ValueError):
            self.verify()

    def test_wrong_class_or_duplicate(self):
        self.case.set("classname", "Other")
        with self.assertRaises(ValueError):
            self.verify()
        self.case.set("classname", SUITE)
        ET.SubElement(self.suite, "testcase", classname=SUITE, name=METHOD)
        self.suite.set("tests", "3")
        with self.assertRaises(ValueError):
            self.verify()

    def test_case_outcome_even_if_counters_are_green(self):
        for tag in ("skipped", "failure", "error"):
            with self.subTest(tag=tag):
                outcome = ET.SubElement(self.case, tag)
                with self.assertRaises(ValueError):
                    self.verify()
                self.case.remove(outcome)

    def test_suite_counters_even_if_cases_are_green(self):
        for key in ("skipped", "errors", "failures", "tests"):
            with self.subTest(key=key):
                original = self.suite.get(key)
                self.suite.set(key, "1")
                with self.assertRaises(ValueError):
                    self.verify()
                self.suite.set(key, original)
