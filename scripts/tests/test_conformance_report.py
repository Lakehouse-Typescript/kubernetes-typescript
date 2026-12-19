import importlib.util
from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET


SCRIPT = Path(__file__).resolve().parents[1] / "conformance-report.py"
SPEC = importlib.util.spec_from_file_location("conformance_report", SCRIPT)
REPORT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(REPORT)


class ConformanceReportTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.names = [f"[sig-test] case {index} [Conformance]" for index in range(5)]
        self.manifest = {"kubernetesVersion": "v1.37.0", "specs": self.names}

    def write_report(self, name, timestamp, cases, dry_run="false", completed_at=None):
        suite = ET.Element("testsuite", timestamp=timestamp)
        properties = ET.SubElement(suite, "properties")
        ET.SubElement(properties, "property", name="DryRun", value=dry_run)
        ET.SubElement(properties, "property", name="SuiteSucceeded", value="true")
        for title, status in cases:
            ET.SubElement(suite, "testcase", name="[It] " + title, status=status)
        path = self.root / name
        ET.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)
        completed = datetime.fromisoformat(completed_at or timestamp)
        if completed.tzinfo is None:
            completed = completed.replace(tzinfo=timezone.utc)
        os.utime(path, (completed.timestamp(), completed.timestamp()))
        return path

    def test_latest_executed_result_and_unique_counts(self):
        first = self.write_report("junit_1.xml", "2026-01-01T00:00:00", [
            (self.names[0], "passed"), (self.names[1], "passed"), (self.names[2], "skipped"),
        ])
        second = self.write_report("junit_2.xml", "2026-01-02T00:00:00", [
            (self.names[0], "failed"), (self.names[1], "skipped"), (self.names[3], "passed"),
            ("[sig-test] another release [Conformance]", "passed"),
        ])
        result = REPORT.summarize([second, first, first], self.manifest)
        self.assertEqual((result["passed"], result["failed"], result["skipped"], result["unseen"]), (2, 1, 1, 1))
        self.assertEqual(result["score"], 40.0)
        self.assertEqual(result["reports"], 2)
        self.assertEqual(len(result["unrecognized"]), 1)
        self.assertEqual(len(result["remaining"]), 3)

    def test_dry_runs_and_missing_reports_are_rejected(self):
        dry_run = self.write_report("junit_dry.xml", "2026-01-01T00:00:00", [(self.names[0], "passed")], "true")
        with self.assertRaisesRegex(ValueError, "DryRun=false"):
            REPORT.summarize([dry_run], self.manifest)
        with self.assertRaisesRegex(ValueError, "does not exist"):
            REPORT.summarize([self.root / "missing.xml"], self.manifest)

    def test_interrupted_cases_remain_incomplete(self):
        report = self.write_report("junit_1.xml", "2026-01-01T00:00:00", [(self.names[0], "interrupted")])
        tree = ET.parse(report)
        ET.SubElement(tree.getroot().find("testcase"), "error", type="interrupted")
        tree.write(report, encoding="utf-8")
        result = REPORT.summarize([report], self.manifest)
        self.assertEqual(result["incomplete"], 1)
        self.assertEqual(result["failed"], 0)

    def test_timezone_free_reports_use_completion_time(self):
        first = self.write_report("first.xml", "2026-01-01T12:00:00", [(self.names[0], "failed")],
                                  completed_at="2026-01-01T10:05:00")
        second = self.write_report("second.xml", "2026-01-01T11:00:00", [(self.names[0], "passed")],
                                   completed_at="2026-01-01T11:05:00")
        result = REPORT.summarize([second, first], self.manifest)
        self.assertEqual((result["passed"], result["failed"]), (1, 0))

    def test_zoned_reports_use_their_timestamp_and_duration(self):
        first = self.write_report("first.xml", "2026-01-01T12:00:00+02:00", [])
        suite = ET.parse(first)
        suite.getroot().set("time", "7200")
        suite.write(first, encoding="utf-8")
        second = self.write_report("second.xml", "2026-01-01T11:00:00+00:00", [])
        self.assertGreater(REPORT.suite_time(ET.parse(first).getroot(), first),
                           REPORT.suite_time(ET.parse(second).getroot(), second))

    def test_complete_run_requires_one_successful_suite(self):
        first = self.write_report("junit_1.xml", "2026-01-01T00:00:00", [(name, "passed") for name in self.names[:2]])
        second = self.write_report("junit_2.xml", "2026-01-02T00:00:00", [(name, "passed") for name in self.names[2:]])
        self.assertFalse(REPORT.summarize([first, second], self.manifest)["completeRun"])
        full = self.write_report("junit_3.xml", "2026-01-03T00:00:00", [(name, "passed") for name in self.names])
        self.assertTrue(REPORT.summarize([first, second, full], self.manifest)["completeRun"])


if __name__ == "__main__":
    unittest.main()
