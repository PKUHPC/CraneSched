"""Summarize the CI jobs and enforce the required workflow result."""
import json
import os
from pathlib import Path
import re


def case_summary(expected, passed, report):
    if not expected:
        return ['No case totals were reported.']

    counts = {'Passed': passed}
    failures = []
    if report:
        details = json.loads(report)
        failures = details['failed']
        skipped = details['skipped']
        if (not isinstance(failures, list)
                or not all(isinstance(case, str) and re.fullmatch(r'TC[0-9]+(?:\.[0-9]+)*|Case [1-9][0-9]*', case)
                           for case in failures)
                or type(skipped) is not int or skipped < 0 or passed + len(failures) + skipped > expected):
            raise ValueError('Invalid integration case report')
        counts.update(Failed=len(failures), Skipped=skipped, Incomplete=expected - passed - len(failures) - skipped)
    else:
        counts['Not passed'] = expected - passed

    lines = [f'#### Integration cases ({expected} planned)', '',
             '| Outcome | Cases | Share of planned |', '| --- | ---: | ---: |']
    lines.extend(f'| {label} | {count} | {count / expected:.2%} |' for label, count in counts.items())
    if failures:
        lines.extend(['', '#### Failed cases', ''])
        lines.extend(f'- `{case}`' for case in failures)
    elif not report and passed < expected:
        lines.extend(['', 'This run reported aggregate counts only. Failed case IDs are unavailable.'])
    return lines


def main():
    jobs = json.loads(os.environ['JOB_RESULTS'])
    scope = jobs.get('scope', {})
    scope_outputs = scope.get('outputs', {})
    scope_result = scope.get('result', 'missing')
    run_ci = scope_outputs.get('run_ci')
    scope_reason = scope_outputs.get('reason', '')
    integration = jobs.get('integration', {}).get('outputs', {})
    upload = os.environ['PUBLISH_REQUESTED'] == 'true'
    complete = integration.get('complete') == 'true'
    expected = int(integration.get('expected') or '0')
    passed = int(integration.get('passed') or '0')
    results = {name: jobs.get(name, {}).get('result', 'missing')
               for name in ('build', 'integration', 'publish')}

    skipped_for_scope = (scope_result == 'success' and run_ci == 'false' and not upload
                         and all(results[name] == 'skipped' for name in ('build', 'integration', 'publish')))
    full_ci_passed = (scope_result == 'success' and run_ci == 'true'
                      and all(results[name] == 'success' for name in ('build', 'integration'))
                      and complete and expected > 0 and passed == expected
                      and results['publish'] == ('success' if upload else 'skipped'))
    success = skipped_for_scope or full_ci_passed

    scope_line = f'- Scope check: {scope_result}'
    if scope_reason:
        scope_line += f' ({scope_reason})'
    lines = ['### Build, Test and Publish', '',
             scope_line,
             f"- Build: {results['build']}",
             f"- Integration: {results['integration']}",
             f"- Package upload: {results['publish']} (requested: {str(upload).lower()})"]
    if not skipped_for_scope:
        lines.extend(['', *case_summary(expected, passed, integration.get('case_report'))])
    report = '\n'.join(lines)
    with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a') as summary:
        summary.write(report + '\n')
    print(report, flush=True)
    if not success:
        raise SystemExit('A required phase failed, was cancelled, skipped or incomplete.')
    if skipped_for_scope:
        print('Full CI skipped for ignored documentation, non-CI workflow, or review config changes.')
    else:
        print('All requested CI phases completed successfully.')


if __name__ == '__main__':
    main()
