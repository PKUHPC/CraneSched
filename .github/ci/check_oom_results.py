"""Require all four kernel OOM cases in the native CTest report."""
import sys
import xml.etree.ElementTree as ET

suite = 'OomCgroupIntegrationTest.'
expected = {
    suite + 'ChildOomAtTaskLimitDespiteShellExitZero',
    suite + 'ChildOomAtStepLimitDespiteShellExitZero',
    suite + 'ChildOomAtJobLimitDespiteShellExitZero',
    suite + 'ManualSigkillIsNotAnOom',
}
cases = [case for case in ET.parse(sys.argv[1]).iter('testcase') if case.get('name', '').startswith(suite)]
passed = {case.get('name') for case in cases
          if case.get('status') == 'run' and not any(child.tag in ('skipped', 'failure', 'error') for child in case)}
if len(cases) != len(expected) or passed != expected:
    sys.exit(f'Expected all four OOM cases to run. Missing passes: {sorted(expected - passed)}, reported: {len(cases)}')
