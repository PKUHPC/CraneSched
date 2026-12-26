# Build, Test and Publish

Triggers, path filters, concurrency groups, inputs, and job topology are defined in
[ci.yaml](../workflows/ci.yaml).

## Operational notes

- `CI Result` is the repository's required status check. Pull requests and merge queue entries
  that only touch ignored paths skip build and integration jobs while still reporting a passing
  `CI Result`.
- A skipped draft PR run attaches `CI Result (skipped)` to that commit; when marking a draft PR
  ready without pushing a new commit, wait for the newly triggered run to finish before merging.
- RPMs already uploaded before a `master` push run is cancelled remain in the package repository.
- **Re-run all jobs** reuses the original workflow and scripts. To build an older revision with
  current scripts, use **Run workflow** on `master` and set `source_ref` to the desired commit.
- Fix formatting diagnostics locally with `clang-format` (`.clang-format` / `.clang-format-proto`)
  and `gofmt`.

## External contracts

- The read-only golden tree and the empty `/workspace` must share an XFS filesystem with reflink
  enabled. A missing baseline starts a cold build. A failed clone stops the build immediately.
- `harness_ref` (when blank) is resolved by the runner launcher: matching product branch first,
  then `master`.
- To upgrade the Dev image for all self-hosted jobs, update the `&dev_image` digest in
  [ci.yaml](../workflows/ci.yaml). The build job's `CI_TEST_TARGET` sets the Test image push target.
- Integration live logs stream per-shard progress; the `CI Result` summary renders case counts and
  failed case IDs (older suite revisions report aggregate counts only).
- Repository variables and secrets:
  - `CRANE_CI_GOPROXY` (optional Go module proxy override).
  - `HTTPS_PROXY` (optional secret used only during CMake dependency downloads; compilation and
    native tests run without proxy variables).
  - `CCREPO_URL`, `CCREPO_USERNAME`, `CCREPO_PASSWORD` (RPM repository upload credentials).

## Helper scripts

| Script | Purpose |
| --- | --- |
| `check_scope.py` | Evaluate PR / merge-group immutable SHAs against `on.push.paths-ignore` in `ci.yaml` |
| `build_product.sh` | Build, test and package the selected product revision in a private workspace |
| `build_golden_tree.sh` | Produce a checked C++ golden build tree baseline |
| `upload_packages.sh` | Upload packaged RPMs to the package repository |
| `summarize_ci.py` | Validate job outcomes and render the `CI Result` step summary |

Keep CI helper filenames underscore-separated. Validate shell edits with `bash -n` and workflow
edits with `actionlint`.
