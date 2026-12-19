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
- Use **Re-run all jobs** to retry the same revision and inputs, or **Run workflow** to choose new
  inputs.
- Fix formatting and Go static-check diagnostics locally with `clang-format`
  (`.clang-format` / `.clang-format-proto`), `gofmt`, `go vet`, and `make -C go lint`.

## External contracts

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
| `build_product.sh` | Build, test and package the selected product revision on the golden tree overlay |
| `build_golden_tree.sh` | Produce a checked C++ golden build tree baseline |
| `upload_packages.sh` | Upload packaged RPMs to the package repository |
| `summarize_ci.py` | Validate job outcomes and render the `CI Result` step summary |

Keep CI helper filenames underscore-separated. Validate shell edits with `bash -n` and workflow
edits with `actionlint`.
