# projectData.arrow 0.1.0.9000

* Manifest records written by `save_arrow_dataset()` and `write_arrow_manifest()`
  now carry `HelpTopic`, defaulting to the object name (Dataset and Table
  resources alike), so `projectData::data_help()` works for Arrow resources. The
  default is set even before an Rd page exists; the data package supplies the
  matching `\alias{}`, which roxygen2 generates for a documented object.
  Reconciliation fills in a missing or blank topic on existing records of this
  adapter, and keeps any nonempty topic, hand-written `Title`s and records of other
  adapters. Existing data packages are repaired by running
  `write_arrow_manifest()` in the source tree and reinstalling; the payload is
  not rewritten.

# projectData.arrow 0.1.0

First release of the 'projectData' adapter for native Arrow data.

* Loaders `projectData.arrow::dataset` (disk-backed Arrow Dataset) and
  `projectData.arrow::table` (Arrow Table materialized at first access) serve
  data from an installed data package on first retrieval, without attaching
  'arrow' or 'projectData'.
* Supported formats: Parquet, Arrow IPC files (Feather v2), delimited text,
  newline-delimited JSON, and, as Tables only, Feather v1 and IPC streams.
  Hive and directory partitioning are supported.
* Authoring functions `save_arrow_dataset()` and `write_arrow_manifest()` add a
  resource to a package source tree and reconcile its manifest, in staged,
  verified, journaled transactions guarded by a package lock. See
  `vignette("authoring-arrow-data")`.

## Test history

* The Linux split-filesystem child's `TMPDIR` is now a directory owned by the
  parent test, so the child's R session directory is removed even if the child
  is killed. The killed-child test compares canonical paths, so it also passes
  when `TMPDIR` is reached through a symlink.
* A wrong-build rejection is now tested inside the child itself.
* The recovery test for an interrupted 0.0.0.9006 prune now runs through a
  symlink to the package directory. For the recovery instructions, see
  0.0.0.9008.

Development history follows.

# projectData.arrow 0.0.0.9008

## Bug fixes

* Mixed pruning (`write_arrow_manifest(prune_stale = TRUE)`) now handles a
  retained damaged record with repeated `Loader` fields. R's `read.dcf()` uses
  the last occurrence, so the temporary validation copy now follows that rule,
  and a repeated Loader no longer lets a damaged resource's validator run. The
  manifest written to disk keeps every original line.

* When an interrupted 0.0.0.9006 prune left the manifest absent, the recovery
  error now names the verified backup (`<stage>/backup/manifest.dcf`) and its
  destination (`inst/projectData/manifest.dcf`). Copy the backup there, keep the
  staging directory, and rerun `write_arrow_manifest()` on the package. The
  writer verifies the restored manifest and cleans up the stage. The generic
  recovery error no longer tells the user to delete the staging directory.

* The Linux split-filesystem tests keep their mount probe and copied fixture
  files in temporary directories owned by `withr`, and the child process checks
  that it loaded the expected adapter before running its test body.

# projectData.arrow 0.0.0.9006

## Bug fixes

* `write_arrow_manifest(prune_stale = TRUE)` now applies to a retained damaged
  record the Resource, Source and Objects rules that need only the manifest
  (the same `check_descriptor_fields()` used by the loader's validator). A
  record whose `Objects` differ from its resource name used to be kept while a
  stale record was pruned, leaving a manifest the loader rejects. Pruning is now
  refused before anything changes. Only the check that reads the damaged files is
  skipped.

* The scratch copy used to validate a mixed-pruning candidate no longer relies on
  a fixed unregistered loader id, so a callback a caller registered as
  `projectData.arrow::waived` is never invoked or replaced. Each healthy
  record's validator now runs once per write instead of twice.

* `write_arrow_manifest(prune_stale = TRUE)` no longer deletes the manifest
  outright when it prunes the last record. The manifest is renamed into the
  writer's private staging directory, so an interrupted prune can always be
  rolled back. Before, a writer that died after the deletion and before the
  commit marker left recovery renaming the restored copy back into
  `inst/projectData`. That rename fails when `inst/projectData` is on another
  filesystem than the package root (`EXDEV`), and it left the manifest absent
  and every later writer failing the same way. On such a layout the prune is now
  refused up front, with the manifest and package unchanged and an explanation.
  If a 0.0.0.9006 journal was already left behind with the manifest absent, see
  the recovery steps under 0.0.0.9008.
  


# projectData.arrow 0.0.0.9005

## Bug fixes

* `write_arrow_manifest(prune_stale = TRUE)` now validates the complete
  candidate manifest before it replaces the existing one. A retained record of a
  damaged resource used to be copied in with only its resource ID checked, so a
  manifest projectData rejects (for example duplicate `Options` keys, or an
  object name also declared by another record) could be committed. Every record
  now goes through projectData's reader, including rules that span records. The
  only check waived for a retained record is its loader's validator, which needs
  the damaged resource; its text is still kept verbatim.

* Recovery no longer risks leaving a `manifest.dcf.restore-*` file in
  `inst/projectData` when the recovering process is killed. The scratch copy of
  the manifest backup is now made at a fixed name inside the interrupted save's
  private staging directory, so the next writer identifies it as its own, redoes
  the copy and deletes it with the stage. Nothing is cleaned up by file-name
  pattern, so files of the package author are never touched. Staging
  directories and packages are otherwise unchanged.

# projectData.arrow 0.0.0.9004

## Bug fixes

* Authoring now probes the staged Dataset with a serial (single-threaded) scan.
  With threads, Arrow's CSV readahead on Windows could decode, and fail on,
  a value far beyond the first parser block, so a late conversion error was
  raised at `save` instead of at the first query that scans it. Behaviour now
  matches the documented first-block validation on every platform.

* Authoring no longer replaces a loader the caller has registered. Writing the
  manifest used to re-register this package's default
  `projectData.arrow::dataset` and `projectData.arrow::table` declarations over
  any existing ones and then "restore" the defaults, so a custom validator was
  skipped during the write and lost afterwards. Ordinary writes now use the
  caller's declarations as registered and temporarily add only the Arrow loaders
  that are missing, removing them again on exit, including after an error or
  interrupt. When `write_arrow_manifest(prune_stale = TRUE)` keeps the record of
  a damaged resource, that record is carried over unchanged and is the only one
  exempt from validation, for that write only; healthy records are still
  validated by the registered loader. This now also holds when the marker
  exists but is malformed (for example an invalid `Marker` field), not only when
  it is missing; an invalid directory without an existing record is still never
  registered.

* Recovering an interrupted save no longer overwrites or deletes an unrelated
  file named `inst/projectData/manifest.dcf.restore`. Restoring the manifest
  from its verified backup used a fixed scratch path next to the manifest, so
  any file already there was replaced and then consumed by the final rename.
  The backup is now copied to a unique temporary file in the same directory,
  checked against the recorded checksum and renamed into place. If the copy,
  check or rename fails, only that temporary file is removed. The journal and
  verified backup are kept, so the next writer can retry the recovery.

# projectData.arrow 0.0.0.9002

## Manifest reconciliation

* `write_arrow_manifest(prune_stale = TRUE)` no longer deletes the record of a
  resource whose `.pdarrow` directory still exists but whose `pdarrow.dcf`
  marker is missing or invalid. Discovery still ignores unmarked directories, so
  none is ever registered, but a record's expected location is now checked
  before it is judged stale. The damaged resource is reported as skipped with
  the specific problem, and its record, including hand-written fields such as
  `Title`, is kept, even when other stale records are pruned in the same write.
  A genuinely missing directory or placeholder is still stale.

## Documentation

* The README is rewritten to follow `projectData.monocle3` and
  `projectData.Seurat`: who the adapter is for, installation (GitHub only; not on
  CRAN or the blaserlab R-universe), a short author and analyst quickstart with a
  peptide-spectrum match example, a supported-storage table, and a
  troubleshooting table.
* The single `adapter` vignette is replaced by three:
  `vignette("authoring-arrow-data")` (author session, placeholder, manifest and
  when to call `write_arrow_manifest()`, install, fresh-session retrieval),
  `vignette("using-arrow-data")` (consumer session: Dataset handle, query and
  `collect()`, Table materialization, detaching, troubleshooting) and
  `vignette("storage")` (formats, partitioning, resource layout, safety, limits).
  `vignette("adapter")` no longer exists.

## Transactions and locking

* Rollback can be interrupted and repeated. Each undo step is decided from what
  is on disk, not from how far the journal says the previous attempt got, so a
  recovery killed right after it restored the old resource no longer deletes it
  on the next attempt (0.0.0.9001 did). The manifest is backed up and the
  backup verified by checksum before anything changes, and restored only from a
  verified backup. If restoration cannot finish, the journal and backups are
  kept and the writer stops with the staging directory named.
* Journals are versioned (format 2), carry package-relative paths and the
  package name, and are validated in full, including every resolved path
  (links and Windows junctions included), before recovery changes anything. A
  copied package recovers itself and never touches the original.
  **Journals from 0.0.0.9001** (absolute paths, no header) are recovered only
  when every path lies inside the package they are found in; for a copied or
  moved package, or any journal that cannot be validated, recovery stops with
  nothing changed, leaves the staging directory intact and says how to proceed.
* The package lock is an operating-system file lock (new import: filelock) on
  the persistent file `.projectData.arrow-lock`, taken before recovery and held
  until cleanup, for `save_arrow_dataset()` and `write_arrow_manifest()` alike.
  A killed holder cannot leave a stale lock. The wait is bounded by
  `options(projectData.arrow.lock_timeout)` (30 seconds) and the timeout names
  the lock file. A lock *directory* left by 0.0.0.9001 is honoured while its
  owner lives and removed afterwards. The removal is serialized by a short-lived
  guard lock and re-checked under it, so a slow contender can no longer delete
  the lock file another writer has just created and locked. A legacy directory
  whose owner cannot be established is reported as such and never removed. Add
  `.projectData.arrow-*` to `.gitignore` (and keep `^\.projectData\.arrow-` in
  `.Rbuildignore`).
* A second `save_arrow_dataset()` or `write_arrow_manifest()` on the package
  being written, for example from a condition handler running inside a write, is
  refused with class `projectData.arrow_reentrant_lock_error` before it recovers
  or changes anything. Before, it was allowed to proceed and its release dropped
  the outer writer's lock (on Unix; the process-wide lock cannot tell the calls
  apart). The refusal is keyed by canonical package root, so a symbolic link to
  the package is the same package.
* An ordinary R interrupt during a commit or its rollback no longer deletes the
  staging directory. `save_arrow_dataset()` and `write_arrow_manifest()` used to
  decide whether to keep the stage only after `commit_transaction()` returned, so
  an interrupt unwound past that decision and `on.exit()` removed the only backup
  of files already moved out of place. The stage is now kept from just before the
  commit until it succeeds or is rolled back completely; if an interrupt or
  unexpected error escapes, the stage is left for recovery by the next writer and
  the lock is released. Return values and error classes are unchanged. New
  regression tests deliver a real interrupt to a child session (an interrupt
  condition on platforms that cannot).
* `save_arrow_dataset()` and `write_arrow_manifest()` now verify, before the
  first change to a final package path, that every destination stays inside the
  package source root: the resource under `inst/extdata/`, the placeholder under
  `data/`, the manifest under `inst/projectData/`, and any existing path that
  will be moved aside, replaced or removed (including pruning the last manifest
  record). The rules are those recovery applies to a journal entry, so a writer
  never commits to a destination its own journal would later refuse to recover.
  Every existing component of each path is checked, so a missing final name
  below a symbolic link or Windows junction, and a dangling link, are refused
  too. The call stops with class `projectData.arrow_unsafe_destination`, names
  the offending package-relative path, and changes nothing. Before, such a save
  could write through a linked `data/`, `inst/`, `inst/extdata/` or
  `inst/projectData/` into a directory outside the package. Passing
  `package_dir` through a link to the package root is still supported.

## Manifest (user-visible)

* Stale records are no longer dropped silently. A record of this adapter whose
  resource directory or placeholder is missing now makes `write_arrow_manifest()`
  and every `save_arrow_dataset()` in that package stop, before writing, with
  an error of class `projectData.arrow_stale_manifest` that names the resource,
  the missing path and the remedies. The manifest stays byte for byte as it was.
  The old `projectData.arrow_stale` warning is gone.
* New `write_arrow_manifest(prune_stale = TRUE)` deletes such records on
  purpose. Only records of this adapter's loaders that point at their own
  `extdata/<resource>.pdarrow` are eligible; other adapters' records and
  hand-written fields are kept, and files are never deleted.
  `save_arrow_dataset()` returns `removed_stale` as an empty vector.
* A missing record for a valid owned resource is still reconstructed.

## Delimited text

* With a declared `schema` and `header = TRUE`, every fragment's header row is
  read with the configured delimiter, quoting and `skip_rows` and must list the
  schema's file columns in order (partition fields from directory names are not
  expected). Mismatches in any fragment are rejected at authoring. Values are
  still validated only near the start of each file; a later value that does not
  convert surfaces as an Arrow error at the first query that scans it, and
  retrieval stays lazy. This is now documented.

## MassIVE-KB recipe

* Counts and bytes taken from `charge=<n>` directory names are reported as
  `eligible_fragments` and `eligible_bytes` (under `eligibility`), not as
  observed pruning, which the recipe does not measure. `read_bytes` is now
  `rchar_delta_bytes`, the Linux `/proc/self/io` `rchar` counter (bytes
  requested of read calls, including cached reads), `NA` elsewhere. Agreement
  with the TSV tally (`agreement`, `groups_agree`) is reported separately from
  `performance` and `measurements`.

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
