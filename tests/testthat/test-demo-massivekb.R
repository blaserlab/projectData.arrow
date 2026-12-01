# A small generated fixture exercises the demonstration recipe offline. The
# full MassIVE-KB build is opt-in: set PROJECTDATA_ARROW_MASSIVEKB_TSV.

recipe <- new.env()
sys.source(system.file("recipes", "massivekb.R", package = "projectData.arrow"), envir = recipe)

fixture_tsv <- function(rows = 4000L, path = tempfile(fileext = ".tsv"), seed = 7821L) {
  set.seed(seed)
  psms <- data.frame(
    seq_col = paste0("PEP", sample.int(300, rows, TRUE), "K"),
    z_col = sample(2:4, rows, TRUE, prob = c(0.6, 0.3, 0.1)),
    filename = paste0("file", sample.int(25, rows, TRUE), ".mzML"),
    scan = sample.int(1e7, rows),
    extra = "ignored",
    stringsAsFactors = FALSE
  )
  utils::write.table(psms, path, sep = "\t", quote = FALSE, row.names = FALSE)
  path
}

test_that("the recipe builds, counts and queries a fixture, and agrees with the independent tally", {
  skip_if_not_installed("callr")
  tsv <- fixture_tsv()
  pkg <- demo$demo_source_package(withr::local_tempdir(), "massivekbFixture")
  work <- withr::local_tempdir()
  cols <- c(peptide = "seq_col", charge = "z_col", source_file = "filename", scan = "scan")
  expect_error(recipe$massivekb_build(tsv, work, pkg), "do not guess")
  expect_error(recipe$massivekb_build(tsv, work, pkg, columns = c(peptide = "nope", charge = "z_col",
                                                                     source_file = "filename", scan = "scan")),
               "Not in the TSV header")
  build <- suppressMessages(recipe$massivekb_build(tsv, work, pkg, columns = cols, min_rows = 1000))
  rep <- build$report
  expect_equal(rep$input_rows, 4000)
  expect_equal(rep$output_rows, rep$input_rows)
  expect_true(rep$groups_agree)
  expect_true(rep$gate_passed)
  expect_equal(rep$source$md5, unname(tools::md5sum(tsv)))
  expect_equal(rep$parquet_files, 3L)

  # The gate refuses a snapshot below the manuscript threshold.
  expect_warning(
    suppressMessages(recipe$massivekb_build(tsv, work, pkg, name = "small", columns = cols, min_rows = 1e7)),
    "Gate failed"
  )

  lib <- file.path(withr::local_tempdir(), "lib")
  demo$demo_install(pkg, lib)
  tally <- recipe$massivekb_tally(tsv, "z_col", "filename")
  q <- recipe$massivekb_query_report("massivekbFixture", lib = c(lib, adapter_lib()), charge = 2L, tally = tally)
  expect_true(q$correct$exact_match)
  expect_equal(q$pruning$files_selected, 1L)
  expect_lt(q$pruning$bytes_selected, q$pruning$bytes_total)
  expect_true(is.numeric(q$performance$elapsed_seconds))
})

test_that("the full MassIVE-KB build is opt-in", {
  tsv <- Sys.getenv("PROJECTDATA_ARROW_MASSIVEKB_TSV")
  skip_if(!nzchar(tsv), "set PROJECTDATA_ARROW_MASSIVEKB_TSV (and the *_COLUMNS variables) to run the full build")
  cols <- strsplit(Sys.getenv("PROJECTDATA_ARROW_MASSIVEKB_COLUMNS"), ",", fixed = TRUE)[[1L]]
  skip_if(length(cols) != 4L, "PROJECTDATA_ARROW_MASSIVEKB_COLUMNS must list peptide,charge,filename,scan source names")
  pkg <- demo$demo_source_package(withr::local_tempdir(), "massivekbData")
  build <- recipe$massivekb_build(tsv, withr::local_tempdir(), pkg,
                                  columns = stats::setNames(cols, c("peptide", "charge", "source_file", "scan")))
  expect_true(build$report$gate_passed)
})
