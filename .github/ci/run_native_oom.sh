#!/usr/bin/env bash
set -euo pipefail
: "${CRANE_TEST_MEMORY_CGROUP_ROOT:?a delegated memory cgroup is required}"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp "$1/CTestTestfile.cmake" "$work/"
ctest --test-dir "$work" -L '^kernel$' --no-tests=error --output-on-failure --output-junit "$work/results.xml"
python3 - "$work/results.xml" <<'PY'
import sys
import xml.etree.ElementTree as ET

suite = 'OomCgroupIntegrationTest.'
expected = {
    suite + 'ChildOomAtTaskLimitDespiteShellExitZero',
    suite + 'ChildOomAtStepLimitDespiteShellExitZero',
    suite + 'ChildOomAtJobLimitDespiteShellExitZero',
    suite + 'ManualSigkillIsNotAnOom',
}
cases = ET.parse(sys.argv[1]).findall('.//testcase')
passed = {case.get('name') for case in cases if case.get('status') == 'run' and case.find('skipped') is None}
if len(cases) != len(expected) or passed != expected:
    sys.exit(f'Expected all four OOM cases to run. Missing passes: {sorted(expected - passed)}, reported: {len(cases)}')
PY
