#!/usr/bin/env python3
"""Summarize observed Kubernetes conformance results from Ginkgo JUnit reports."""

import argparse
import json
from datetime import datetime
from pathlib import Path
import xml.etree.ElementTree as ET


MANIFEST = Path(__file__).resolve().parents[1] / "upstream/v1.37/conformance.json"
FAILED = {"failed", "error", "timedout", "panicked", "invalid"}
INCOMPLETE = {"aborted", "interrupted"}
SKIPPED = {"skipped", "pending"}


def report_files(paths):
    files = set()
    for path in paths:
        if path.is_dir():
            files.update(candidate.resolve() for candidate in path.rglob("junit*.xml"))
        elif path.is_file():
            files.add(path.resolve())
        else:
            raise ValueError(f"Report path does not exist: {path}")
    if not files:
        raise ValueError("No JUnit reports were found")
    return sorted(files)


def suite_time(suite, path):
    timestamp = suite.get("timestamp")
    if timestamp is None:
        return path.stat().st_mtime
    parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        return path.stat().st_mtime
    return parsed.timestamp() + float(suite.get("time", "0"))


def summarize(paths, manifest):
    specs = set(manifest["specs"])
    outcomes = {}
    skipped = set()
    unrecognized = set()
    complete_run = False
    files = report_files(paths)
    for path in files:
        root = ET.parse(path).getroot()
        suites = list(root.iter("testsuite"))
        if not suites:
            raise ValueError(f"No test suites in {path}")
        for suite in suites:
            dry_run = suite.find("./properties/property[@name='DryRun']")
            if dry_run is None or dry_run.get("value") != "false":
                raise ValueError(f"Expected a live Ginkgo report with DryRun=false: {path}")
            observed_at = (suite_time(suite, path), str(path))
            suite_passed = set()
            for case in suite.findall("testcase"):
                name = case.get("name", "")
                if not name.startswith("[It] ") or "[Conformance]" not in name:
                    continue
                name = name[len("[It] "):]
                if name not in specs:
                    unrecognized.add(name)
                    continue
                status = case.get("status", "").lower()
                if status in INCOMPLETE:
                    result = "incomplete"
                elif case.find("failure") is not None or case.find("error") is not None or status in FAILED:
                    result = "failed"
                elif case.find("skipped") is not None or status in SKIPPED:
                    skipped.add(name)
                    continue
                elif status == "passed":
                    result = "passed"
                    suite_passed.add(name)
                else:
                    raise ValueError(f"Unknown test status {status!r} for {name!r} in {path}")
                previous = outcomes.get(name)
                if previous is None or observed_at >= previous[0]:
                    outcomes[name] = (observed_at, result)
            succeeded = suite.find("./properties/property[@name='SuiteSucceeded']")
            if succeeded is not None and succeeded.get("value") == "true" and suite_passed == specs:
                complete_run = True
    passed = {name for name, (_, result) in outcomes.items() if result == "passed"}
    failed = {name for name, (_, result) in outcomes.items() if result == "failed"}
    incomplete = {name for name, (_, result) in outcomes.items() if result == "incomplete"}
    skipped -= passed | failed | incomplete
    unseen = specs - passed - failed - incomplete - skipped
    return {
        "kubernetesVersion": manifest["kubernetesVersion"],
        "total": len(specs),
        "passed": len(passed),
        "failed": len(failed),
        "incomplete": len(incomplete),
        "skipped": len(skipped),
        "unseen": len(unseen),
        "score": round(100 * len(passed) / len(specs), 1),
        "reports": len(files),
        "completeRun": complete_run,
        "unrecognized": sorted(unrecognized),
        "remaining": [{"name": name, "status": "failed" if name in failed else "incomplete" if name in incomplete
                       else "skipped" if name in skipped else "unseen"}
                      for name in sorted(specs - passed)],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path, help="JUnit XML files or report directories")
    parser.add_argument("--json", action="store_true", help="Print the complete summary as JSON")
    parser.add_argument("--list-remaining", action="store_true", help="List failed, skipped, and unseen specifications")
    parser.add_argument("--require-all", action="store_true", help="Require a successful live suite covering every specification")
    args = parser.parse_args()
    try:
        manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
        result = summarize(args.reports, manifest)
    except (OSError, ValueError, KeyError, ET.ParseError) as error:
        parser.error(str(error))
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(f"Kubernetes {result['kubernetesVersion']} conformance evidence")
        print(f"Passed {result['passed']}/{result['total']} ({result['score']}/100)")
        print(f"Failed {result['failed']}, incomplete {result['incomplete']}, skipped {result['skipped']}, "
              f"unseen {result['unseen']}, reports {result['reports']}")
        print(f"Complete live run {'recorded' if result['completeRun'] else 'pending'}")
        if result["unrecognized"]:
            print(f"Unrecognized conformance names {len(result['unrecognized'])}")
        if args.list_remaining:
            for entry in result["remaining"]:
                print(f"{entry['status']}\t{entry['name']}")
    return 1 if args.require_all and (not result["completeRun"] or result["passed"] != result["total"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
