#!/usr/bin/env bash
set -euo pipefail
download_proxy=${HTTPS_PROXY:-}
unset HTTP_PROXY HTTPS_PROXY ALL_PROXY http_proxy https_proxy all_proxy

[[ "$CI_DEV_IMAGE" =~ @sha256:[a-f0-9]{64}$ ]]
getent passwd "$(id -u)" >/dev/null
getent group "$(id -g)" >/dev/null

source_sha="$CI_SOURCE_SHA"
source_checkout="$PWD"
golden_root="/ci/golden/native-rhel10-amd64/${CI_DEV_IMAGE##*@sha256:}/ci-debug"
artifact_dir="/ci/attempts/${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}/build"

[[ -d /workspace && -z "$(find /workspace -mindepth 1 -print -quit)" ]]
mkdir -p "$(dirname "$artifact_dir")"
mkdir "$artifact_dir"
git config --global --add safe.directory /workspace

if golden=$(readlink -e "$golden_root/latest") && [[ -d "$golden/.git" ]]; then
  echo "Cloning golden tree: $golden"
  (
    # Include .git without applying the source directory's metadata to the mount root.
    shopt -s dotglob nullglob
    time cp -a --reflink=always --no-preserve=ownership -- "$golden"/* /workspace/
  )
else
  echo 'Using a private cold build.'
  git init /workspace
fi

git -C /workspace config remote.origin.url "$(git -C "$source_checkout" remote get-url origin)"
git -C /workspace fetch --update-shallow --depth=1 --no-tags "$source_checkout" "$source_sha"
if git -C /workspace rev-parse --verify HEAD >/dev/null 2>&1; then
  git -C /workspace update-index --refresh
fi
git -C /workspace checkout --force --detach "$source_sha"
cd -P /workspace
[[ "$(git rev-parse HEAD)" == "$source_sha" ]]
[[ -z "$(git status --porcelain --untracked-files=no)" ]]

export SOURCE_DATE_EPOCH="$(git log -1 --format=%ct)"
export CPM_SOURCE_CACHE=/ci/cache/cpm
mkdir -p "$CPM_SOURCE_CACHE" "$CCACHE_DIR" "$CCACHE_TEMPDIR"

make -C go protos
(cd go && go vet -mod=readonly ./...)
make -C go test

HTTPS_PROXY="$download_proxy" cmake --preset ci-debug
cmake --build --preset ci-debug --target crane_unit_tests --parallel "${BUILD_JOBS:-16}"
ctest --test-dir cmake-build-ci-debug --output-on-failure
cmake --build --preset ci-debug --parallel "${BUILD_JOBS:-16}"

make -C go clean
make -C go all tool PREFIX=/usr STRIP=true CHECK_GPU=0

package_dir=$(mktemp -d /tmp/crane-packages.XXXXXXXX)
trap 'rm -rf -- "$package_dir"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

(cd cmake-build-ci-debug && cpack -G RPM -B "$package_dir")

GITHUB_TOKEN="$CI_PACKAGING_TOKEN" make -C go package SKIP_REBUILD=true CHECK_GPU=0 \
  GORELEASER_SNAPSHOT=false GORELEASER_RELEASE_ARGS=--skip=publish,validate
shopt -s nullglob
packages=("$package_dir"/*.rpm go/build/dist/*.rpm)

expected_version="$(< VERSION)"
expected_names=(cranesched-cranectld cranesched-craned cranesched-client cranesched-plugin cranesched-slurm-compat)
[[ "${#packages[@]}" == "${#expected_names[@]}" ]]
declare -A actual_names=()
for package in "${packages[@]}"; do
  metadata="$(rpm -qp --queryformat '%{NAME} %{VERSION} %{ARCH}' "$package")"
  read -r name version architecture <<< "$metadata"
  [[ "$version" == "$expected_version" && "$architecture" == x86_64 ]]
  actual_names["$name"]=1
done

for name in "${expected_names[@]}"; do
  [[ -n "${actual_names[$name]:-}" ]]
done

mkdir -p "$artifact_dir/packages/rpm"
cp "${packages[@]}" "$artifact_dir/packages/rpm/"
printf 'rpm_dir=%s\n' "$artifact_dir/packages/rpm" >> "$GITHUB_OUTPUT"
