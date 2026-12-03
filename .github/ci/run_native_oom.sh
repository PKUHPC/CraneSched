#!/usr/bin/env bash
set -euo pipefail
bundle=$(realpath "$1")
image=$2
# CTest discovery records the absolute path of the built executable.
binary_dir=/workspace/cmake-build-ci-debug/test/Craned
# The mount below exposes only this disposable container's memory domain.
docker run --rm -i --network=none --cgroupns=private --pids-limit=128 \
  --memory=512m --memory-swap=512m --oom-score-adj=-1000 \
  --cap-add SYS_ADMIN --security-opt apparmor=unconfined \
  --mount "type=bind,source=$bundle,target=$binary_dir,readonly" \
  --workdir "$binary_dir" --entrypoint /bin/bash "$image" -seu -o pipefail <<'RUN'
root=$(mktemp -d)
mount -t cgroup2 cgroup2 "$root"
[[ $(cat /proc/self/cgroup) == '0::/' && $(cat "$root/memory.max") == 536870912 ]]
mkdir "$root/runner"
echo $$ > "$root/runner/cgroup.procs"
echo +memory > "$root/cgroup.subtree_control"
export CRANE_TEST_MEMORY_CGROUP_ROOT="$root"
work=$(mktemp -d)
cp CTestTestfile.cmake "$work/"
setpriv --bounding-set=-sys_admin --no-new-privs \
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
RUN
