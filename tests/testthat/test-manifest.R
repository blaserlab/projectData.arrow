df <- fixture_df()

manifest_text <- function(pkg) readLines(file.path(pkg, "inst", "projectData", "manifest.dcf"))

test_that("a save writes the resource, a recognized placeholder and one manifest record", {
  pkg <- new_pkg()
  res <- save_quiet(df, "psms", package_dir = pkg, partitioning = "charge")
  expect_true(all(file.exists(res$directory, res$placeholder, res$manifest)))
  expect_equal(res$manifest_status, "added")
  txt <- manifest_text(pkg)
  expect_true("Resource: psms" %in% txt)
  expect_true("Loader: projectData.arrow::dataset" %in% txt)
  expect_true("Source: extdata/psms.pdarrow" %in% txt)
  expect_true("RecordedClass: Dataset" %in% txt)
  expect_true("AdapterPackage: projectData.arrow" %in% txt)
  expect_true(projectData.arrow:::is_our_placeholder(res$placeholder, "psms"))
  save_quiet(arrow::as_arrow_table(df), "tbl", package_dir = pkg, access = "table")
  expect_true("Loader: projectData.arrow::table" %in% manifest_text(pkg))
  expect_true("RecordedClass: Table" %in% manifest_text(pkg))
})

test_that("manifest reconciliation is idempotent to the byte", {
  pkg <- new_pkg()
  save_quiet(df, "a", package_dir = pkg)
  save_quiet(df, "b", package_dir = pkg)
  first <- readBin(file.path(pkg, "inst/projectData/manifest.dcf"), "raw", 1e5)
  res <- manifest_quiet(pkg)
  expect_false(attr(res, "written"))
  expect_true(all(res$status == "unchanged"))
  expect_equal(readBin(file.path(pkg, "inst/projectData/manifest.dcf"), "raw", 1e5), first)
  manifest_quiet(pkg)
  expect_equal(readBin(file.path(pkg, "inst/projectData/manifest.dcf"), "raw", 1e5), first)
  expect_s3_class(res, "data.frame")
  expect_equal(attr(res, "manifest"), file.path(normalizePath(pkg), "inst/projectData/manifest.dcf"))
})

test_that("a missing owned record is reconciled back from a valid marked resource", {
  pkg <- new_pkg()
  save_quiet(df, "a", package_dir = pkg)
  before <- readBin(file.path(pkg, "inst/projectData/manifest.dcf"), "raw", 1e5)
  file.remove(file.path(pkg, "inst/projectData/manifest.dcf"))
  res <- manifest_quiet(pkg)
  expect_equal(res$status, "added")
  expect_equal(readBin(file.path(pkg, "inst/projectData/manifest.dcf"), "raw", 1e5), before)
})

test_that("records of other adapters and hand-written fields are preserved", {
  pkg <- new_pkg()
  dir.create(file.path(pkg, "inst", "extdata", "cells"), recursive = TRUE)
  dir.create(file.path(pkg, "inst", "projectData"))
  dir.create(file.path(pkg, "data"))
  cells <- "cells"
  save(cells, file = file.path(pkg, "data", "cells.rda"))
  writeLines(c(
    "ManifestVersion: 1", "",
    "Resource: cells", "Loader: projectData.Seurat::seurat", "Source: extdata/cells", "Objects: cells",
    "Title: Hand written title", "AdapterPackage: projectData.Seurat", "",
    "Resource: trajectory", "Loader: projectData.monocle3::cds", "Source: extdata/cells", "Objects: trajectory",
    "AdapterPackage: projectData.monocle3"
  ), file.path(pkg, "inst/projectData/manifest.dcf"))
  save_quiet(df, "psms", package_dir = pkg)
  txt <- manifest_text(pkg)
  expect_true(all(c("Loader: projectData.Seurat::seurat", "Loader: projectData.monocle3::cds",
                    "Title: Hand written title", "Loader: projectData.arrow::dataset") %in% txt))
  expect_equal(sum(txt == "Resource: psms"), 1L)
  # Updating the record keeps a title an author adds to it.
  txt <- sub("^(Resource: psms)$", "\\1", txt)
  at <- which(txt == "Resource: psms")
  txt <- append(txt, "Title: Peptide-spectrum matches", after = at)
  writeLines(txt, file.path(pkg, "inst/projectData/manifest.dcf"))
  save_quiet(df, "psms", package_dir = pkg, overwrite = TRUE, access = "table")
  txt <- manifest_text(pkg)
  expect_true("Title: Peptide-spectrum matches" %in% txt)
  expect_true("Loader: projectData.arrow::table" %in% txt)
  expect_false("Loader: projectData.arrow::dataset" %in% txt)
})

test_that("conflicting owners, duplicate names and foreign placeholders abort before anything is written", {
  pkg <- new_pkg()
  dir.create(file.path(pkg, "inst", "projectData"), recursive = TRUE)
  writeLines(c("ManifestVersion: 1", "", "Resource: psms", "Loader: someone::else", "Source: extdata/x", "Objects: psms"),
             file.path(pkg, "inst/projectData/manifest.dcf"))
  before <- fingerprint(pkg)
  expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_conflict")
  expect_equal(fingerprint(pkg), before)

  pkg <- new_pkg()
  dir.create(file.path(pkg, "inst", "projectData"), recursive = TRUE)
  writeLines(c("ManifestVersion: 1", "", "Resource: other", "Loader: someone::else", "Source: extdata/x", "Objects: psms"),
             file.path(pkg, "inst/projectData/manifest.dcf"))
  before <- fingerprint(pkg)
  expect_error(save_quiet(df, "psms", package_dir = pkg), "already declared by resource 'other'")
  expect_equal(fingerprint(pkg), before)

  pkg <- new_pkg()
  dir.create(file.path(pkg, "data"))
  psms <- data.frame(x = 1)
  save(psms, file = file.path(pkg, "data", "psms.rda"))
  before <- fingerprint(pkg)
  expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_foreign_placeholder")
  expect_error(save_quiet(df, "psms", package_dir = pkg, overwrite = TRUE), class = "projectData.arrow_foreign_placeholder")
  expect_equal(fingerprint(pkg), before)
  write.csv(psms, file.path(pkg, "data", "other.csv"))
  expect_error(save_quiet(df, "other", package_dir = pkg), "not a single other.rda")
})

test_that("malformed manifests are rejected before any write", {
  bad <- list(
    "ManifestVersion: 2",
    c("ManifestVersion: 1", "", "Resource: a", "Loader: x::y", "", "Resource: a", "Loader: x::y"),
    c("ManifestVersion: 1", "", "Resource: a", "Loader: x::y", "Bogus: 1"),
    c("ManifestVersion: 1", "", "Loader: x::y"),
    "this is not dcf at all: [",
    c("Resource: a", "Loader: x::y")
  )
  for (lines in bad) {
    pkg <- new_pkg()
    dir.create(file.path(pkg, "inst", "projectData"), recursive = TRUE)
    writeLines(lines, file.path(pkg, "inst/projectData/manifest.dcf"))
    before <- fingerprint(pkg)
    expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_manifest_error")
    expect_error(manifest_quiet(pkg), class = "projectData.arrow_manifest_error")
    expect_equal(fingerprint(pkg), before)
  }
})

test_that("write_arrow_manifest warns about stale records, skips unplaceable resources and drops stale ones", {
  pkg <- new_pkg()
  save_quiet(df, "a", package_dir = pkg)
  save_quiet(df, "b", package_dir = pkg)
  unlink(res_dir(pkg, "a"), recursive = TRUE)
  expect_warning(res <- manifest_quiet(pkg), class = "projectData.arrow_stale")
  expect_equal(res$status[res$resource == "a"], "removed")
  expect_false("Resource: a" %in% manifest_text(pkg))

  # A resource whose placeholder was deleted is not registered either.
  file.remove(file.path(pkg, "data", "b.rda"))
  expect_warning(manifest_quiet(pkg), class = "projectData.arrow_stale")
  expect_false(file.exists(file.path(pkg, "inst/projectData/manifest.dcf")))

  # A marked resource without a placeholder is skipped, with a reason.
  pkg <- new_pkg()
  save_quiet(df, "c", package_dir = pkg)
  file.remove(file.path(pkg, "data", "c.rda"))
  file.remove(file.path(pkg, "inst/projectData/manifest.dcf"))
  expect_warning(res <- manifest_quiet(pkg), class = "projectData.arrow_skipped")
  expect_equal(res$status, "skipped")
})

test_that("only a demonstrably owned resource is replaced, and only with overwrite", {
  pkg <- new_pkg()
  res <- save_quiet(df, "psms", package_dir = pkg)
  expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_exists")
  res2 <- save_quiet(df[1:2, ], "psms", package_dir = pkg, overwrite = TRUE)
  expect_true(res2$replaced)
  expect_equal(nrow(collect_any(open_saved(pkg, "psms"))), 2L)
  expect_equal(res2$manifest_status, "unchanged")

  # A look-alike directory with no marker is never replaced, with or without overwrite.
  dir.create(res_dir(pkg, "mine"))
  writeLines("precious", file.path(res_dir(pkg, "mine"), "notes.txt"))
  before <- fingerprint(pkg)
  expect_error(save_quiet(df, "mine", package_dir = pkg, overwrite = TRUE), class = "projectData.arrow_not_owned")
  expect_equal(fingerprint(pkg), before)

  # One piece of evidence is not enough: marker without manifest entry and placeholder.
  save_quiet(df, "lone", package_dir = pkg)
  file.remove(file.path(pkg, "data", "lone.rda"))
  txt <- manifest_text(pkg)
  start <- which(txt == "Resource: lone")
  writeLines(txt[-(start:(start + 6L))], file.path(pkg, "inst/projectData/manifest.dcf"))
  expect_error(save_quiet(df, "lone", package_dir = pkg, overwrite = TRUE), class = "projectData.arrow_not_owned")
})

test_that("argument errors are classed and leave no trace", {
  pkg <- new_pkg()
  before <- fingerprint(pkg)
  expect_error(save_quiet(df, "1bad", package_dir = pkg), "syntactically valid")
  expect_error(save_quiet(df, ".hidden", package_dir = pkg), "syntactically valid")
  expect_error(save_quiet(df, "ok", package_dir = pkg, access = "stream"), "access")
  expect_error(save_quiet(df, "ok", package_dir = pkg, overwrite = NA), "overwrite")
  expect_error(save_quiet(df, "ok", package_dir = pkg, format = "orc"), "Unsupported `format`")
  expect_error(save_quiet(1:3, "ok", package_dir = pkg), "must be a path")
  expect_error(save_quiet("/no/such/file.parquet", "ok", package_dir = pkg), "does not exist")
  expect_error(save_quiet(df, "ok", package_dir = file.path(pkg, "nowhere")), "not an existing directory")
  expect_error(save_quiet(df, "ok", package_dir = withr::local_tempdir()), "not an R package source")
  expect_equal(fingerprint(pkg), before)
})

test_that("a documentation reminder names the object, and is silent once documented", {
  pkg <- new_pkg()
  msgs <- capture_messages(save_arrow_dataset(df, "psms", package_dir = pkg))
  expect_match(msgs, "No documentation topic for 'psms'", all = FALSE)
  writeLines(c("#' Peptides", "\"psms\""), file.path(pkg, "R", "data.R"))
  msgs <- capture_messages(save_arrow_dataset(df, "psms", package_dir = pkg, overwrite = TRUE))
  expect_no_match(msgs, "No documentation")
})

test_that("projectData_loaders declares both loaders with the contracted storage", {
  l <- projectData_loaders()
  expect_equal(vapply(l, function(x) x$id, ""), c("projectData.arrow::dataset", "projectData.arrow::table"))
  expect_equal(vapply(l, function(x) x$storage, ""), c("disk-backed", "memory"))
  expect_equal(vapply(l, function(x) x$needs_work_dir, NA), c(FALSE, FALSE))
  expect_true(all(vapply(l, function(x) is.function(x$discover) && is.function(x$validate), NA)))
})
