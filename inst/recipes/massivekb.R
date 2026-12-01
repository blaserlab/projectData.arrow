# MassIVE-KB demonstration recipe for projectData.arrow (opt-in; not run by
# routine checks and never downloaded by the package).
#
# Source: the MassIVE-KB v1 Human HCD spectral library, "All Candidate library
# spectra", downloaded from the MassIVE website as a zipped TSV (see the Zenodo
# record 10.5281/zenodo.14973856 for the click path). Each row is one
# peptide-spectrum match (PSM). The published compilation reports 30,504,897
# PSMs for 1,601,479 unique peptidoforms; that figure is a reference value, not
# an assertion. The MassIVE-KB reference spectra are documented as CC0 on the
# MassIVE documentation site; the Zenodo deposit of the MGF is CC-BY-4.0.
# Record the export, date and terms you actually downloaded under.
#
# Column names. Only "filename" and "scan" are named in the Zenodo description.
# The peptide and charge column names are NOT verified here: read the header
# with massivekb_header() and pass them in `columns`. Nothing below guesses.
#
# Usage (after extracting the zip to a TSV on disk):
#
#   source(system.file("recipes", "massivekb.R", package = "projectData.arrow"))
#   massivekb_header("candidate_library_spectra.tsv")
#   build <- massivekb_build(
#     "candidate_library_spectra.tsv", work_dir = "massivekb-work", package_dir = "massivekbData",
#     columns = c(peptide = "<header name>", charge = "<header name>",
#                 source_file = "filename", scan = "scan")
#   )
#   build$report
#   massivekb_query_report("massivekbData")     # after installing the data package
#
# What the reports claim. Two kinds of entries are kept apart:
#   * agreement: exact equality of the Parquet package with the independently
#     streamed TSV tally (row counts, per-group counts, the query result). These
#     are assertions and must hold on every machine.
#   * measurements / performance: bytes, seconds, peak memory and the Linux
#     read counter. They depend on hardware, cache state and platform, are never
#     asserted, and are NA where the platform does not provide them.
# Partition pruning is NOT measured. `eligibility` counts the fragments and bytes
# whose Hive directory name (charge=<n>) matches the query's charge filter; that
# is what a scan may skip, not what it skipped. Observed pruning would need an
# execution-level measurement (a trace of the files actually opened), which this
# recipe does not take.
#
# The data package is created outside Git; keep the work directory and the
# package source out of version control.

massivekb_header <- function(tsv) {
  con <- if (grepl("\\.gz$", tsv)) gzfile(tsv, "rt") else file(tsv, "rt")
  on.exit(close(con))
  strsplit(readLines(con, n = 1L), "\t", fixed = TRUE)[[1L]]
}

massivekb_source_record <- function(tsv) {
  list(
    file = normalizePath(tsv), bytes = file.size(tsv), md5 = unname(tools::md5sum(tsv)),
    modified = format(file.mtime(tsv), tz = "UTC", usetz = TRUE),
    retrieved_on = as.character(Sys.Date()), header = massivekb_header(tsv)
  )
}

# An independent tally: base R streams the TSV once and counts rows overall and per
# (charge, source file), without Arrow. Assumes no embedded tabs or line breaks.
massivekb_tally <- function(tsv, charge_col, source_col, chunk = 1e6) {
  con <- if (grepl("\\.gz$", tsv)) gzfile(tsv, "rt") else file(tsv, "rt")
  on.exit(close(con))
  header <- strsplit(readLines(con, n = 1L), "\t", fixed = TRUE)[[1L]]
  ci <- match(charge_col, header)
  si <- match(source_col, header)
  if (anyNA(c(ci, si))) stop("charge or source column not in the header", call. = FALSE)
  field <- function(lines, k) sub(sprintf("^(?:[^\t]*\t){%d}([^\t]*).*$", k - 1L), "\\1", lines, perl = TRUE)
  rows <- 0
  parts <- list()
  repeat {
    lines <- readLines(con, n = chunk)
    if (!length(lines)) break
    rows <- rows + length(lines)
    tab <- table(paste(field(lines, ci), field(lines, si), sep = "\t"))
    parts[[length(parts) + 1L]] <- data.frame(key = names(tab), n = as.numeric(tab))
  }
  all <- do.call(rbind, parts)
  summed <- rowsum(all$n, all$key)
  keys <- strsplit(rownames(summed), "\t", fixed = TRUE)
  by_group <- data.frame(
    charge = vapply(keys, `[`, "", 1L), source_file = vapply(keys, `[`, "", 2L),
    n = as.numeric(summed[, 1L]), stringsAsFactors = FALSE
  )
  list(rows = rows, by_group = by_group)
}

massivekb_build <- function(tsv, work_dir, package_dir, name = "psms",
                            columns = c(peptide = NA, charge = NA, source_file = "filename", scan = "scan"),
                            types = c(charge = "int32", scan = "int64"),
                            min_rows = 1e7, published_psms = 30504897) {
  stopifnot(file.exists(tsv), dir.exists(package_dir))
  need <- c("peptide", "charge", "source_file", "scan")
  if (!setequal(names(columns), need) || anyNA(columns)) {
    stop("`columns` must name the source column for each of: ", paste(need, collapse = ", "),
         ". Read the header with massivekb_header() and do not guess.", call. = FALSE)
  }
  header <- massivekb_header(tsv)
  absent <- setdiff(columns, header)
  if (length(absent)) {
    stop("Not in the TSV header: ", paste(absent, collapse = ", "), "\nHeader: ", paste(header, collapse = ", "),
         call. = FALSE)
  }
  dir.create(work_dir, showWarnings = FALSE, recursive = TRUE)
  timing <- list()
  tick <- function(label, expr) {
    t0 <- proc.time()[["elapsed"]]
    value <- force(expr)
    timing[[label]] <<- proc.time()[["elapsed"]] - t0
    value
  }

  source_record <- massivekb_source_record(tsv)
  tally <- tick("tally_seconds", massivekb_tally(tsv, columns[["charge"]], columns[["source_file"]]))

  # Explicit schema for every header column: text except where a type is declared.
  sch <- do.call(arrow::schema, lapply(header, function(h) {
    key <- names(columns)[match(h, columns)]
    type <- if (!is.na(key) && key %in% names(types)) types[[key]] else "string"
    arrow::field(h, switch(type, int32 = arrow::int32(), int64 = arrow::int64(), arrow::utf8()))
  }))
  parquet_dir <- file.path(work_dir, "psms-parquet")
  unlink(parquet_dir, recursive = TRUE)
  tick("convert_seconds", {
    ds <- arrow::open_dataset(tsv, format = "tsv", schema = sch, skip_rows = 1L, quoting = FALSE)
    query <- do.call(dplyr::select, c(list(ds), stats::setNames(lapply(columns, as.name), names(columns))))
    arrow::write_dataset(query, parquet_dir, format = "parquet", partitioning = "charge")
  })

  authored <- tick("author_seconds", {
    res <- projectData.arrow::save_arrow_dataset(
      parquet_dir, name, package_dir = package_dir, format = "parquet", partitioning = "hive"
    )
    projectData.arrow::write_arrow_manifest(package_dir = package_dir)
    res
  })

  out <- arrow::open_dataset(file.path(package_dir, "inst", "extdata", paste0(name, ".pdarrow"), "payload"),
                             partitioning = arrow::hive_partition(charge = arrow::int32()))
  output_rows <- as.numeric(dplyr::collect(dplyr::count(out))$n)
  by_group <- dplyr::collect(dplyr::count(out, charge, source_file))
  by_group$charge <- as.character(by_group$charge)
  merged <- merge(tally$by_group, as.data.frame(by_group), by = c("charge", "source_file"), all = TRUE,
                  suffixes = c("_tsv", "_parquet"))
  payload <- list.files(file.path(package_dir, "inst", "extdata", paste0(name, ".pdarrow"), "payload"),
                        recursive = TRUE, full.names = TRUE)
  report <- list(
    source = source_record, input_rows = tally$rows, output_rows = output_rows,
    groups_agree = isTRUE(all(merged$n_tsv == merged$n_parquet, na.rm = FALSE)),
    published_psms = published_psms, difference_from_published = tally$rows - published_psms,
    gate_min_rows = min_rows, arrow_version = as.character(utils::packageVersion("arrow")),
    measurements = list(
      input_bytes = source_record$bytes, parquet_bytes = sum(file.size(payload)), parquet_files = length(payload),
      timing = timing
    )
  )
  report$gate_passed <- report$input_rows >= min_rows && report$input_rows == report$output_rows && report$groups_agree
  saveRDS(report, file.path(work_dir, "build-report.rds"))
  if (!report$gate_passed) {
    warning("Gate failed: need >= ", min_rows, " input rows, identical output count and per-group agreement. ",
            "Do not use these results in the manuscript.", call. = FALSE)
  }
  list(report = report, authored = authored)
}

# Linux only. VmHWM is the peak resident set of the whole process, including what
# was resident before the query. NA where /proc is not available.
peak_rss_kb <- function(path = "/proc/self/status") {
  if (!file.exists(path)) return(NA_real_)
  line <- grep("^VmHWM:", readLines(path, warn = FALSE), value = TRUE)
  if (!length(line)) return(NA_real_)
  as.numeric(gsub("\\D", "", line))
}

# Linux only: the `rchar` field of /proc/self/io, a running total of the bytes the
# process asked read-like system calls for. It counts reads served from the page
# cache and reads of anything (libraries, metadata), not just bytes that came off
# storage, so it is not "bytes read from disk" and not evidence of which fragments
# were opened. NA where the file is not available (macOS, Windows, restricted /proc).
proc_io_rchar <- function(path = "/proc/self/io") {
  if (!file.exists(path)) return(NA_real_)
  line <- tryCatch(grep("^rchar:", readLines(path, warn = FALSE), value = TRUE), error = function(e) character())
  if (!length(line)) return(NA_real_)
  as.numeric(gsub("\\D", "", line))
}

# Runs the declared query in a fresh process against an installed data package.
# Returns the query result and three separate parts: `agreement` (exact-match
# assertions against the TSV tally, NULL without a tally), `eligibility` (what the
# directory names make eligible for the filter; not observed pruning) and
# `performance` (hardware dependent; never asserted).
massivekb_query_report <- function(package, lib = NULL, charge = 2L, tally = NULL, name = "psms") {
  out <- callr::r(function(package, name, charge, peak_rss_kb, proc_io_rchar) {
    projectData::data_config(messages = FALSE)
    projectData::data_attach(package)
    ds <- get(name)
    files <- ds$files
    eligible <- grepl(paste0("(^|/)charge=", charge, "/"), files)
    charge_value <- charge
    rchar0 <- proc_io_rchar()
    t0 <- proc.time()[["elapsed"]]
    res <- dplyr::collect(dplyr::count(dplyr::filter(ds, charge == charge_value), source_file, sort = TRUE))
    elapsed <- proc.time()[["elapsed"]] - t0
    list(
      result = as.data.frame(res),
      performance = list(
        elapsed_seconds = elapsed, peak_rss_kb = peak_rss_kb(),
        rchar_delta_bytes = proc_io_rchar() - rchar0
      ),
      eligibility = list(
        fragments_total = length(files), eligible_fragments = sum(eligible),
        bytes_total = sum(file.size(files)), eligible_bytes = sum(file.size(files[eligible]))
      )
    )
  }, list(package, name, charge, peak_rss_kb, proc_io_rchar), libpath = c(lib, .libPaths()), show = FALSE)
  agreement <- NULL
  if (!is.null(tally)) {
    want <- tally$by_group[tally$by_group$charge == as.character(charge), c("source_file", "n")]
    got <- out$result
    got <- got[order(got$source_file), ]
    want <- want[order(want$source_file), ]
    agreement <- list(rows_returned = nrow(got), exact_match = isTRUE(all.equal(
      as.numeric(got$n), want$n, check.attributes = FALSE)) && identical(got$source_file, want$source_file))
  }
  c(out, list(agreement = agreement))
}
