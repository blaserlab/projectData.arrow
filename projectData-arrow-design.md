# projectData.arrow implementation specification

## User-facing contract

Use projectData.arrow, matching the upstream R package name. Ship reusable tabular data. The public object is a native arrow::Dataset or arrow::Table. Authors choose the contract once. Consumers keep using projectData's deferred bindings, collection-aware lookup, aliases and provenance. A cached Dataset can be scanned repeatedly. A one-shot reader would violate that expectation.

```r
# Author a package from an existing Hive-partitioned Parquet directory
projectData.arrow::save_arrow_dataset(
  "derived/psms", "psms", package_dir = ".", format = "parquet",
  partitioning = "hive"
)
projectData.arrow::write_arrow_manifest(package_dir = ".")

# Consumer
projectData::data_attach("massivekbData")
psms |>
  dplyr::filter(charge == 2L) |>
  dplyr::count(source_file, sort = TRUE) |>
  dplyr::collect()
```

The example assumes the demo build normalized source columns to charge and source_file. The filter selects a charge partition and the aggregation returns one row per contributing source file.

## Authoring API

- save_arrow_dataset(x, name, package_dir = ".", format = NULL, access = "auto", schema = NULL, partitioning = NULL, parse_options = list(), overwrite = FALSE). For a local file or homogeneous directory, preserve the contents and directory structure. Infer only unambiguous formats and verify them while authoring. Disambiguate Feather versions and IPC file versus stream by their contents or require an explicit identifier and verify it. For an in-memory data.frame, Arrow Table, or native Dataset, write a new Parquet resource by default. For v1, support explicit IPC file output too. Stream Dataset inputs through Arrow's dataset writer. Reject unsupported writer/format pairs and explain how to package a prewritten file. Broad read coverage does not depend on implementing every writer.
- For file inputs, partitioning = NULL means no partition interpretation. Accept explicit Hive or ordered directory field names and portable types. For object inputs, distinguish reading existing partition keys from choosing output partition columns. Never repartition silently. Accept only documented, serializable parser settings for the format, including delimiter, quoting and header handling where supported. Error on unused arguments. Prove the API accepts these options in the minimum supported Arrow build.
- write_arrow_manifest(package_dir = ".") reconciles all owned resources, returns the sibling-style authoring result invisibly and is idempotent. Mirror the existing helpers' return fields for paths and documentation guidance. projectData_loaders() returns both declarations. No registration side effects on attachment.

## Format and access matrix

| Stored format | Auto return on first access | Scan behavior |
|---|---|---|
| Parquet file or directory | Dataset via open_dataset | Column projection, partition pruning, and eligible row-group pruning using statistics |
| IPC file / Feather v2 | Dataset, canonical Arrow format ipc | Columnar, batch-oriented scan. Partition pruning on declared partitions. No Parquet row-group statistics guarantee |
| CSV, TSV, other delimited text | Dataset with explicit delimiter, parser settings and schema | Batch scan. Filters can reduce results, but selected files still require text parsing |
| Newline-delimited JSON | Dataset with format json | Batch scan of records. Selected files require parsing. Reject top-level JSON arrays |
| Feather v1 | Table, single file | Use read_ipc_file(as_data_frame = FALSE) on verified versions, or the supported legacy reader. Legacy input only |
| IPC stream saved to a file | Table, single file, via read_ipc_stream(as_data_frame = FALSE) | The encoding supports sequential batches. Materialization is this adapter's repeatable Table contract. Streaming conversion to Parquet during authoring is a separate option |

Resolve auto while authoring. access = "dataset" must fail for a Table-only encoding. access = "table" explicitly materializes any supported resource at first access; for Dataset-compatible inputs use an Arrow-native conversion and verify the result class. Store the resolved choice. Never silently collect to an R data.frame, switch a Dataset to a Table, or cache a stream cursor. Memory mapping does not turn a Table into a Dataset. Out-of-core scanning does not bound the memory of every join, sort or final result. Treat compression as a codec capability and test compressed text when advertised. Scope v1 to local tabular formats exposed through the R package. ORC support elsewhere in Arrow is insufficient evidence for an R loader.

## Files, discovery and routing

Use data/<name>.rda as a small base-R-printable placeholder, inst/extdata/<name>.pdarrow/ as the owned resource, and inst/projectData/manifest.dcf as the shared manifest. Give the placeholder the public object name and sibling-style retrieval instructions. Plain data() can put the placeholder in the user's workspace and mask a deferred binding. Document removal or explicit collection-qualified retrieval. Never serialize Arrow external pointers in the package.

Keep a versioned adapter metadata file beside a payload/ subdirectory. Record the canonical format, resolved access, relative fragments, schema, parse settings and partition specification. Encode schema as portable Arrow IPC schema data or a zero-row IPC schema fixture. Verify round trips for nested types, int64, dictionary types, time zones and nullability. Keep metadata outside the scanned payload. For text, establish and validate a schema at authoring across fragments. Reject incompatible schema drift and partition/physical column conflicts. Store any expensive integrity hashes at authoring and verify only on explicit audit. No payload scans at registration.

```
ManifestVersion: 1

Resource: psms
Loader: projectData.arrow::dataset
Source: extdata/psms.pdarrow
Objects: psms
RecordedClass: Dataset
AdapterPackage: projectData.arrow
AdapterExport: projectData_loaders
```

Use projectData.arrow::dataset with storage = "disk-backed" and projectData.arrow::table with storage = "memory". Set needs_work_dir = FALSE for both. Each discover(root, context) lists only owned marked directories for its resolved mode. validate(descriptor, root, context) checks descriptor, marker version, mode, path containment, existence and file inventory from metadata. Return TRUE or a diagnostic under the core contract. Neither callback opens an Arrow reader. open(descriptor, paths, context) rechecks containment, uses paths$source and returns the contracted named list. Build a Dataset only over approved fragments with the partition base preserved. Refuse unexpected payload files if opening a directory. Corrupt bytes can surface at first scan; identify that boundary in diagnostics.

A manifest entry with the same resource name as the placeholder takes precedence over standard discovery. Generate and round-trip DCF with projectData helpers. Preserve unrelated records and hand-maintained descriptive fields. Reject duplicate names, conflicting owners, unmanaged placeholders and malformed manifests before writing anything. Reconcile a missing owned record from a valid marked resource. A stale record pointing to a missing resource should produce a diagnostic before mutation. Stage and verify each save, coordinate concurrent writers at package scope and roll back all affected files on failure. A retry after an interrupted write should detect and recover a coherent previous or new state. overwrite = TRUE applies only to demonstrably owned resources.

## Portability and dependencies

Copy regular local files into owned storage. Reject absolute/drive/UNC/URI paths in stored metadata, traversal and nested links escaping the root, including directory junctions. Resolve containment against the real resource root, permitting a symlinked package library and projectData's legitimate source-layout staging links. Check both source and destination before replacing anything. Reopen from a relocated installation with the authoring source removed and the installation read-only. Preserve the working directory. An outstanding Dataset references the installed files for its lifetime.

Import projectData and arrow in the adapter only. Set the Arrow version floor from tested public APIs. Test the minimum supported version and a current full build. Feature-check optional formats/codecs and fail with the resource, format and remedy. Data packages can Suggest the adapter for mixed collections. A missing adapter must leave ordinary resources available. Use dplyr in examples/tests as needed. No downloads, package installs, or namespace attachments on lookup.

## Acceptance criteria

1. Build and install a generated mixed data package into a fresh library. Inventory and attach without opening a reader. Retrieve each resource by deferred name and explicit lookup, with the promised class and storage declaration. Suffix aliases share one opening. A fresh session with a missing adapter still resolves an ordinary dataset.
2. Exercise each matrix row with a small deterministic fixture. Compare values, types, nulls, projection, filter and grouped counts to an independent expected result. Include Feather v1 and v2, IPC stream versus file, custom delimiter, NDJSON, empty typed tables, a multi-fragment directory, partition keys absent from physical files and schema mismatch outside the first fragment. Assert a Dataset request on a stream fails before writes. A Dataset-mode query may read metadata at opening and scan data on execution. Instrument calls to rule out eager whole-table readers.
3. Verify that the base data() placeholder prints retrieval instructions with neither dependency attached. Check one effective catalog entry for the public name. Reconciliation twice yields identical manifest bytes. Exercise a shared manifest already containing Seurat/Monocle entries, conflicts, foreign placeholders, partial writes, overwrite rollback and concurrent saves.
4. Install, relocate, remove the source and run queries from a different working directory against a read-only installation. Cover spaces, symlinked library roots, malformed metadata, missing and extra fragments, traversal and escaping links. Check no writes under the install root. Run small offline tests on Linux, macOS and Windows. Run R CMD check and installed-package integration tests; condition only genuinely unavailable optional capabilities.
5. Keep the large demo opt-in. Report source and output row counts, input and Parquet bytes, returned rows, elapsed time and peak RSS for a declared query in a fresh process. Compare exact results against a separately streamed TSV tally. Verify partition pruning by inspecting selected fragments or tracing reads. Keep correctness assertions separate from hardware-dependent performance measurements.

## Manuscript demonstration

Use the MassIVE-KB v1 Human HCD spectral library's **All Candidate library spectra** zipped TSV. Each row represents a peptide-spectrum match. The published compilation reports 30,504,897 PSMs across 1,601,479 unique peptidoforms. The Zenodo deposit distributes a 49.9 GB compressed MGF of spectra. The linked MassIVE workflow supplies the tabular metadata required here.

Acquire and checksum the candidate TSV, record the export/version, date, headers, redistribution terms and actual parsed row count. Extract it to disk and scan the TSV with an explicit schema, retaining peptide identification, precursor charge, source filename and scan identifier after checking their source names. Write Parquet partitioned by charge. Preserve PSM multiplicity. Use a small generated fixture for CI and put the full data build in a separate demonstration data package or reproducible external build. Gate manuscript results on at least 10,000,000 actual input rows and identical output count. Record discrepancies from the published snapshot. The source count is published; the export and benchmark have not been run for this design.

## Codex implementation prompt

Implement projectData.arrow in a new standalone R package using this specification. Read the projectData adapter vignette and both sibling packages' authoring helpers, placeholder implementation, manifest conflict handling and installed-package tests before editing. Use their public conventions. Implement the two loaders and three exports, portable typed metadata, transactional authoring and the format matrix above. Start with a vertical slice from a source-package Parquet fixture through install, fresh-session lookup and a filtered native Dataset query. Then add text, NDJSON, IPC file, Feather v1 and IPC stream fixtures and explicit Table access. For every format, demonstrate that the returned class and actual I/O strategy match the catalog declaration. Exercise real minimum/current Arrow builds and report optional features that were unavailable. Supply package help, an adapter vignette and an opt-in MassIVE-KB demonstration recipe. Run and report the acceptance suite and R CMD check. Limit changes to the new adapter. Keep full-size data outside Git and routine CI. Report implemented coverage, test commands, observed results and any unverified paths.

## References

- [projectData adapter contract at the November 28 commit](https://github.com/blaserlab/projectData/blob/1630464b3126047a665f2716aa9cb35b9817d2f9/vignettes/adapters.Rmd)
- [Seurat adapter](https://github.com/blaserlab/projectData.Seurat) and [Monocle 3 adapter](https://github.com/blaserlab/projectData.monocle3)
- [Arrow R Dataset formats](https://arrow.apache.org/docs/r/reference/open_dataset.html), [Feather compatibility](https://arrow.apache.org/docs/r/reference/read_feather.html), [IPC streams](https://arrow.apache.org/docs/r/reference/read_ipc_stream.html)
- [MassIVE-KB candidate spectra documentation](https://ccms-ucsd.github.io/MassIVEDocumentation/massivekb/) and [published snapshot and acquisition instructions](https://zenodo.org/records/14973856)
