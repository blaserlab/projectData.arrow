# projectData.arrow 0.0.0.9001

* First implementation of the adapter, following `projectData-arrow-design.md`.
* Loaders `projectData.arrow::dataset` (native Arrow Dataset, `disk-backed`) and
  `projectData.arrow::table` (native Arrow Table materialized at first access,
  `memory`), declared by `projectData_loaders()`. Discovery and validation read
  only metadata and file names.
* `save_arrow_dataset()` authors a resource under `inst/extdata/<name>.pdarrow/`
  with a placeholder in `data/` and a manifest record, in one staged, verified,
  journaled transaction guarded by a package-scope lock. Formats: Parquet, IPC
  files (Feather v2), delimited text, newline-delimited JSON, Feather v1 and IPC
  streams (the last two as Tables only). Hive and directory partitioning,
  portable partition types, explicit text schemas and parser settings.
* `write_arrow_manifest()` reconciles this adapter's records and preserves
  other adapters' and hand-written fields; it is idempotent.
* Opt-in MassIVE-KB demonstration recipe in `inst/recipes/massivekb.R`.
* Vignette `adapter`.

## Release testing (unreleased changes)

* GitHub Actions workflow `R-CMD-check.yaml`: Ubuntu, Windows and macOS with
  current Arrow, and Ubuntu pinned to Arrow 14.0.0.2 (version asserted in the
  job). `tools/run-installed-tests.R` runs the suite against the built and
  installed tarball and fails on unexpected skips; `tools/ci-diagnostics.R`
  logs the environment and Arrow capabilities.
* Windows portability: directory junctions are now detected as links by
  real-path comparison (`Sys.readlink()` does not report them); a dead writer's
  lock is now recognized on Windows (it was always treated as alive); the
  link, read-only, killed-writer and concurrent-writer tests no longer skip on
  Windows. Read-only tests verify the install is unwritable before relying on it.
* New tests: a writer terminated mid-transaction from outside, and writers
  released together by a barrier, both with an unrelated manifest record.

## Verification

Hosted GitHub Actions run 46716300864 (commit 08138cb,
https://github.com/blaserlab/projectData.arrow/actions/runs/46716300864). In
every job the installed-package suite had 0 failures (358 passed, 1 skipped:
the opt-in full MassIVE-KB build) and `R CMD check --no-manual` on the built
tarball reported Status OK.

| OS / architecture | R | Arrow |
|---|---|---|
| Linux x86_64 (ubuntu-latest) | 4.6.2 | 26.0.1.1 |
| Linux x86_64 (ubuntu-22.04) | 4.5.3 | 14.0.0.2, the declared floor |
| macOS arm64 | 4.6.2 | 26.0.1.1 |
| Windows x64 | 4.6.2 | 26.0.1.1 |

* On Windows the directory-junction, `icacls` read-only and file-symlink tests
  ran and passed; none was skipped.
* The same hosted runs found and fixed a path-resolution defect (a missing file
  behind a linked ancestor, such as macOS `/var`, was reported as outside its
  resource) in addition to the Windows fixes above.
* Earlier local runs on Linux (R 4.5.2) passed with Arrow 26.0.1.1 and 14.0.0.2.

## Not verified

* Arrow 14.0.0.2 does not compile against R 4.6 (it uses C API entry points R
  4.6 removed), so the declared floor is verified only on R 4.5. It was not
  tested on macOS or Windows. Arrow versions between 14.0.0.2 and 26.0.1.1 and
  Intel macOS were not tested.
* Codecs other than gzip were not exercised; Parquet-internal codecs are not
  feature-checked at authoring.
* The full MassIVE-KB build has not been run. The peptide and charge column
  names of the candidate TSV are not verified (only `filename` and `scan` are
  named in the Zenodo description); the recipe requires them to be passed
  explicitly.
