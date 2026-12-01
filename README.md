# projectData.arrow

<!-- badges: start -->
<!-- badges: end -->

An adapter for [projectData](https://github.com/blaserlab/projectData) that serves
general tabular data from an installed data package as a native Arrow **Dataset**
(repeatedly scannable, disk-backed) or Arrow **Table** (materialized at first
access). Proteomics is the demonstration use case, not a restriction.

Stored formats: Parquet, Arrow IPC files (Feather v2), delimited text,
newline-delimited JSON, and (as Tables) legacy Feather v1 and IPC streams.

## Installation

``` r
remotes::install_github("blaserlab/projectData.arrow")
```

## Authoring a data package

``` r
# From an existing Hive-partitioned Parquet directory, preserved as is
projectData.arrow::save_arrow_dataset(
  "derived/psms", "psms", package_dir = ".", format = "parquet", partitioning = "hive"
)
projectData.arrow::write_arrow_manifest(package_dir = ".")
```

Saves write `inst/extdata/<name>.pdarrow/`, a small placeholder `data/<name>.rda`
and a record in `inst/projectData/manifest.dcf` in one transaction, serialized
by an operating-system lock on the persistent file `.projectData.arrow-lock`
(leave it in place). Add `Suggests: projectData.arrow` to the data package,
`^\.projectData\.arrow-` to its `.Rbuildignore` and `.projectData.arrow-*` to
its `.gitignore`.

A manifest record of this adapter whose files are missing is kept, and stops
`write_arrow_manifest()` and `save_arrow_dataset()` with an explanation; delete
such records deliberately with `write_arrow_manifest(prune_stale = TRUE)`.

## Consuming

``` r
projectData::data_attach("massivekbData")
psms |>
  dplyr::filter(charge == 2L) |>
  dplyr::count(source_file, sort = TRUE) |>
  dplyr::collect()
```

See `vignette("adapter", package = "projectData.arrow")` for the format and
access matrix, partitioning, parser options, ownership rules and limits, and
`inst/recipes/massivekb.R` for the opt-in MassIVE-KB demonstration recipe.
