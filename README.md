# projectData.arrow

<!-- badges: start -->
[![R-CMD-check](https://github.com/blaserlab/projectData.arrow/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/blaserlab/projectData.arrow/actions/workflows/R-CMD-check.yaml)
<!-- badges: end -->

`projectData.arrow` lets an R data package ship **tabular data as a native Arrow
Dataset or Table**, and hands it to analysts on first access from any package
library, without attaching Arrow or projectData to the search path and without
writing to the installed package. The data can be a Parquet, Arrow IPC, delimited
text or newline-delimited JSON file, or a directory of such files. Proteomics
(peptide-spectrum matches) is the demonstration use case, not a restriction.

It is an adapter for [projectData](https://github.com/blaserlab/projectData),
which does the general work (registering installed data packages, resolving
names and conflicts, opening resources lazily, caching and retrying). This
package adds the Arrow-specific part: how to *save* a table into a data package
so that it is portable, and what a *retrieval* returns.

Use it when a table is too large, or too useful to scan repeatedly, to ship as
an ordinary `.rda` dataset: an author packages it once, and an analyst gets back
a disk-backed Arrow **Dataset** to filter, group and summarize with dplyr
before pulling the (small) result into R. Formats that cannot be scanned in
place (Feather v1, IPC streams), or a request for `access = "table"`, return an
in-memory Arrow **Table** instead. If the table is small, ship it as an
ordinary `.rda` dataset; no adapter is needed.

## Installation

``` r
# 1. projectData core (CRAN)
install.packages("projectData")

# 2. The adapter (GitHub); installs arrow, a hard dependency
install.packages("pak")
pak::pak("blaserlab/projectData.arrow")
```

3. **A data package that uses the adapter** is installed like any package. You
   never call `library(projectData.arrow)`: the package's manifest names the
   adapter and projectData loads it on first access.

`projectData.arrow` is not on CRAN or on the blaserlab R-universe, so GitHub is
the only route; if the repository is private for you, `pak` needs a GitHub token
(`GITHUB_PAT`). Analysts who query a Dataset with dplyr verbs also need `dplyr`.

## Quickstart

**Author.** In the source directory of a data package (the one with
`DESCRIPTION`), save a table as a Parquet Dataset partitioned by `charge`:

``` r
psms <- data.frame(
  charge = c(2L, 2L, 3L, 3L, 4L),
  source_file = c("a.mzML", "a.mzML", "b.mzML", "c.mzML", "c.mzML"),
  peptide = c("AK", "BK", "CK", "DK", NA)
)
projectData.arrow::save_arrow_dataset(psms, "psms", package_dir = ".", partitioning = "charge")
```

One call writes the resource, a placeholder and the manifest record, in a single
transaction:

``` text
inst/extdata/psms.pdarrow/       the Parquet files, schema and inventory
data/psms.rda                    placeholder (prints instructions in base R)
inst/projectData/manifest.dcf    entry for psms (created or reconciled)
```

`save_arrow_dataset()` already writes the manifest, so `write_arrow_manifest()`
is not part of the quickstart. It reconciles the manifest with files you added
or restored by other means; see `vignette("authoring-arrow-data")`. Then document
`"psms"` in `R/data.R` (never edited for you), run `devtools::document()`, add
`projectData.arrow` to `Suggests`, and install the package. The `.rda` file is a
**placeholder, not the data**; if `.gitignore` excludes `*.rda`, add
`!data/psms.rda`.

**Analyze.** In a fresh R session, with the data package installed (here called
`peptideData`):

``` r
projectData::data_attach("peptideData")
class(psms)[[1]]
#> [1] "FileSystemDataset"

psms |>
  dplyr::filter(charge >= 3L) |>
  dplyr::count(source_file, sort = TRUE) |>
  dplyr::collect()
#> # A tibble: 2 × 2
#>   source_file     n
#>   <chr>       <int>
#> 1 c.mzML          2
#> 2 b.mzML          1
```

Retrieving `psms` opens a reusable Dataset handle and reads no data; `filter()`
and `count()` only build a query; `collect()` runs it and returns an ordinary
tibble. The complete walk-through, from authoring to retrieval in a fresh
session, is in `vignette("authoring-arrow-data")` and
`vignette("using-arrow-data")`.

## Supported storage

| Stored format | Returned object |
|---|---|
| Parquet file or directory (Hive or directory partitioning kept) | Dataset |
| Arrow IPC file (Feather v2) | Dataset |
| CSV, TSV, delimited text (declared schema and parser settings) | Dataset |
| Newline-delimited JSON | Dataset |
| Feather v1, IPC stream (single file) | Table, materialized at first access |

A Dataset is never silently turned into a Table, and a Table is never silently
collected to a `data.frame`. Local files only; ORC and remote filesystems are
out of scope. `vignette("storage")` has the full format matrix, partitioning,
parser options, ownership rules and limits.

## Documentation and troubleshooting

* `vignette("authoring-arrow-data")`: create, document and install a data
  package, and when to call `write_arrow_manifest()`.
* `vignette("using-arrow-data")`: attach, retrieve, query, detach, troubleshoot.
* `vignette("storage")`: formats, partitioning, what a resource contains, safety
  and limits.
* `?save_arrow_dataset`, `?write_arrow_manifest`, `?projectData_loaders`:
  reference, including condition classes.
* projectData: `vignette("projectData", package = "projectData")` and
  `vignette("adapters", package = "projectData")`.
* `inst/recipes/massivekb.R`: opt-in recipe that builds a large MassIVE-KB
  demonstration package; it never runs in checks.

| Symptom | Cause | What to do |
|---|---|---|
| Catalog shows `unavailable-loader` | The adapter is not installed | Install `projectData.arrow`, then `projectData::data_retry()` |
| `psms` prints instructions after `data("psms")` | The `.rda` placeholder masks the real object | `rm(psms)`, then `projectData::data_attach("<package>")` |
| "missing payload file(s)" at attach or first access | Damaged installation | Reinstall the data package, then attach again (or `data_retry("<collection>")` if already attached) |
| An opening failed once and keeps failing | projectData caches failures | Fix the cause, then `data_retry("<collection>")` |
| `projectData.arrow_stale_manifest` at save | A manifest record points at missing files | Restore the files, or `write_arrow_manifest(prune_stale = TRUE)` |
| `projectData.arrow_exists` at save | The name is already saved | `overwrite = TRUE`, or choose another `name` |
| `projectData.arrow_not_owned` / `_conflict` at save | The existing files or manifest entry cannot be shown to be this adapter's | Choose another `name`, or move the files yourself; nothing was changed |
| A `.projectData.arrow-stage-*` directory in the package | R was killed during a save | The next save recovers it; see `vignette("storage")` |
| Arrow conversion error in a text-format query | A value late in a file does not match the declared type | Declare `string` for columns you cannot vouch for, and re-save |

The persistent file `.projectData.arrow-lock` serializes writers: leave it in
place, and add `^\.projectData\.arrow-` to the data package's `.Rbuildignore`
and `.projectData.arrow-*` to its `.gitignore`.

## Development

``` r
devtools::test()
devtools::check()
```

`NOT_CRAN=true` runs the installed-package integration tests, and
`tools/run-installed-tests.R` runs the suite against the built and installed
tarball and fails on unexpected skips. Release testing and the verified
platforms are recorded in `NEWS.md`.
