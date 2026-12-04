# Build, Test and Publish

Ready pull requests targeting `master` run formatting, native tests, the RPM build and full
integration tests when opened, reopened, updated or marked ready for review. Draft PR events
skip all jobs. Merge queue entries run the same checks on the queue candidate. The required
`PR CI result` check reports the outcome. A push to `master` runs the workflow on the
landed commit and automatically uploads its RPMs after a successful build. A newer push to
`master` cancels the previous master push run, including queued work. Publication and
integration run in parallel. Manual runs upload RPMs only when requested. Push and manual
runs report `CI result`. RPMs already uploaded when a run is cancelled remain in the package repository.
To retry the same workflow run, open its Actions page and choose **Re-run all jobs**.
To select new inputs, use **Run workflow**. Fix formatting diagnostics locally using
the repository’s C++ and proto styles.

## Inputs and outputs

- `source_ref`: product revision; blank uses the selected workflow revision.
- `harness_ref`: optional test-suite revision; blank uses the matching branch, then master.
- `publish_packages`: enable RPM publication; default is false.

Build returns `rpm_dir`, `harness_sha`, `asset_dir` and `test_image` for downstream jobs.
The integration log shows progress for each shard. The integration job sets the shard count
in the [CI workflow](../workflows/ci.yaml).
The CI result page shows case counts and percentages for each outcome and lists failed case IDs.
Older suite revisions provide aggregate counts only.

## Configuration

The configured runner pools use the pinned `CRANE_CI_DEV_IMAGE`; `CRANE_CI_TEST_IMAGE`
selects the Test push target. `CRANE_CI_GOPROXY` optionally overrides the Go module proxy.
The optional `HTTPS_PROXY` secret is passed by the workflow for CMake dependency downloads;
compilation and native tests run without HTTP proxy variables. Publication requires
`CCREPO_URL`, `CCREPO_USERNAME` and `CCREPO_PASSWORD`. Deployment configuration is maintained separately.

## Script entrypoints

| Script | Purpose |
| --- | --- |
| `build_product.sh` | Check, build, test and package the selected product revision |
| `build_golden_tree.sh` | Produce a checked C++ build baseline |
| `upload_packages.sh` | Upload this build's final RPMs |
| `summarize_ci.py` | Report required job results and integration completeness |

CI helper filenames use underscores. Check shell changes with `bash -n` and workflow
changes with a compatible `actionlint` version.
