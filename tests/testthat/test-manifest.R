df <- fixture_df()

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
  expect_equal(attr(res, "manifest"), file.path(normalizePath(pkg, winslash = "/"), "inst/projectData/manifest.dcf"))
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

manifest_bytes <- function(pkg) readBin(file.path(pkg, "inst/projectData/manifest.dcf"), "raw", 1e6)

# A package with another adapter's record and a hand-written title, and two
# resources of this adapter.
mixed_package <- function(env = parent.frame()) {
  pkg <- new_pkg(env = env)
  dir.create(file.path(pkg, "inst", "extdata", "cells"), recursive = TRUE)
  dir.create(file.path(pkg, "data"))
  cells <- "cells"
  save(cells, file = file.path(pkg, "data", "cells.rda"))
  save_quiet(df, "a", package_dir = pkg)
  save_quiet(df, "b", package_dir = pkg)
  path <- file.path(pkg, "inst/projectData/manifest.dcf")
  writeLines(c(
    readLines(path), "",
    "Resource: cells", "Loader: projectData.Seurat::seurat", "Source: extdata/cells", "Objects: cells",
    "Title: Hand written title", "AdapterPackage: projectData.Seurat"
  ), path)
  pkg
}

test_that("a stale record stops write_arrow_manifest before anything changes and names the fix", {
  pkg <- mixed_package()
  unlink(res_dir(pkg, "a"), recursive = TRUE)
  before <- fingerprint(pkg)
  bytes <- manifest_bytes(pkg)
  err <- expect_error(manifest_quiet(pkg), class = "projectData.arrow_stale_manifest")
  msg <- conditionMessage(err)
  expect_match(msg, "'a'", fixed = TRUE)
  expect_match(msg, file.path("inst", "extdata", "a.pdarrow"), fixed = TRUE)
  expect_match(msg, "prune_stale = TRUE", fixed = TRUE)
  expect_no_match(msg, "'b'")
  expect_equal(manifest_bytes(pkg), bytes)
  expect_equal(fingerprint(pkg), before)

  # A missing placeholder is stale too, with its own expected path.
  file.remove(file.path(pkg, "data", "b.rda"))
  before <- fingerprint(pkg)
  err <- expect_error(manifest_quiet(pkg), class = "projectData.arrow_stale_manifest")
  expect_match(conditionMessage(err), file.path("data", "b.rda"), fixed = TRUE)
  expect_match(conditionMessage(err), "'a'", fixed = TRUE)
  expect_equal(fingerprint(pkg), before)
  expect_equal(manifest_bytes(pkg), bytes)
})

test_that("an unrelated save in a package with a stale record is refused and writes nothing", {
  pkg <- mixed_package()
  unlink(res_dir(pkg, "a"), recursive = TRUE)
  before <- fingerprint(pkg)
  err <- expect_error(save_quiet(df, "fresh", package_dir = pkg), class = "projectData.arrow_stale_manifest")
  expect_match(conditionMessage(err), "'a'", fixed = TRUE)
  expect_equal(fingerprint(pkg), before)
  expect_false(dir.exists(res_dir(pkg, "fresh")))
  expect_equal(list.files(pkg, all.files = TRUE, pattern = "^\\.projectData\\.arrow-stage"), character())

  # Saving over the stale record's own name is refused too; restoring or
  # pruning is the way out.
  expect_error(save_quiet(df, "a", package_dir = pkg), class = "projectData.arrow_stale_manifest")
  expect_equal(fingerprint(pkg), before)
  manifest_quiet(pkg, prune_stale = TRUE)
  expect_no_error(save_quiet(df, "a", package_dir = pkg))
  expect_no_error(save_quiet(df, "fresh", package_dir = pkg))
})

# A saved "psms" whose manifest record carries a hand-written Title.
titled_psms <- function(env = parent.frame()) {
  pkg <- new_pkg(env = env)
  save_quiet(df, "psms", package_dir = pkg)
  path <- file.path(pkg, "inst/projectData/manifest.dcf")
  writeLines(c(readLines(path), "Title: Hand written title"), path)
  pkg
}

test_that("saving over a same-name record whose payload is missing is refused for either overwrite", {
  for (overwrite in c(FALSE, TRUE)) {
    pkg <- titled_psms()
    unlink(res_dir(pkg, "psms"), recursive = TRUE)
    before <- fingerprint(pkg)
    bytes <- manifest_bytes(pkg)
    placeholder <- readBin(file.path(pkg, "data/psms.rda"), "raw", 1e6)
    other <- data.frame(id = 1:2, peptide = c("ZZ", "YY"))
    err <- expect_error(
      save_quiet(other, "psms", package_dir = pkg, overwrite = overwrite),
      class = "projectData.arrow_stale_manifest"
    )
    expect_match(conditionMessage(err), file.path("inst", "extdata", "psms.pdarrow"), fixed = TRUE)
    expect_equal(manifest_bytes(pkg), bytes)
    expect_equal(readBin(file.path(pkg, "data/psms.rda"), "raw", 1e6), placeholder)
    expect_false(dir.exists(res_dir(pkg, "psms")))
    expect_equal(fingerprint(pkg), before)
    expect_equal(list.files(pkg, all.files = TRUE, pattern = "^\\.projectData\\.arrow-stage"), character())
  }
})

test_that("saving over a same-name record whose placeholder is missing is refused for either overwrite", {
  for (overwrite in c(FALSE, TRUE)) {
    pkg <- titled_psms()
    file.remove(file.path(pkg, "data/psms.rda"))
    before <- fingerprint(pkg)
    bytes <- manifest_bytes(pkg)
    err <- expect_error(
      save_quiet(data.frame(id = 1:2), "psms", package_dir = pkg, overwrite = overwrite),
      class = "projectData.arrow_stale_manifest"
    )
    expect_match(conditionMessage(err), file.path("data", "psms.rda"), fixed = TRUE)
    expect_true(dir.exists(res_dir(pkg, "psms")))
    expect_false(file.exists(file.path(pkg, "data/psms.rda")))
    expect_equal(manifest_bytes(pkg), bytes)
    expect_equal(fingerprint(pkg), before)
    expect_equal(list.files(pkg, all.files = TRUE, pattern = "^\\.projectData\\.arrow-stage"), character())
  }
})

test_that("a healthy same-name resource still raises arrow_exists without overwrite", {
  pkg <- titled_psms()
  before <- fingerprint(pkg)
  expect_error(save_quiet(data.frame(id = 1:2), "psms", package_dir = pkg), class = "projectData.arrow_exists")
  expect_equal(fingerprint(pkg), before)
})

test_that("a healthy same-name resource can still be overwritten, keeping its Title", {
  pkg <- titled_psms()
  expect_no_error(save_quiet(data.frame(id = 1:2), "psms", package_dir = pkg, overwrite = TRUE))
  expect_true("Title: Hand written title" %in% manifest_text(pkg))
  expect_equal(nrow(collect_any(open_saved(pkg, "psms"))), 2L)
})

test_that("prune_stale deletes only stale records of this adapter and keeps the rest", {
  pkg <- mixed_package()
  unlink(res_dir(pkg, "a"), recursive = TRUE)
  file.remove(file.path(pkg, "data", "b.rda"))
  expect_error(write_arrow_manifest(pkg, prune_stale = NA), "prune_stale")
  res <- manifest_quiet(pkg, prune_stale = TRUE)
  expect_equal(sort(res$resource[res$status == "removed"]), c("a", "b"))
  expect_true(attr(res, "written"))
  txt <- manifest_text(pkg)
  expect_equal(grep("^Resource:", txt, value = TRUE), "Resource: cells")
  expect_true(all(c("Title: Hand written title", "Loader: projectData.Seurat::seurat") %in% txt))
  # Files are never deleted: the valid resource directory for b remains.
  expect_true(dir.exists(res_dir(pkg, "b")))
  # Idempotent, and the package is usable again.
  # b's directory is still there without its placeholder, so it is reported as skipped.
  expect_warning(again <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
  expect_false(attr(again, "written"))
  expect_warning(manifest_quiet(pkg), class = "projectData.arrow_skipped")
  expect_no_error(save_quiet(df, "c", package_dir = pkg))
})

test_that("pruning handles a stale record in the last position and an only record", {
  pkg <- new_pkg()
  save_quiet(df, "keep", package_dir = pkg)
  save_quiet(df, "last", package_dir = pkg)
  txt <- manifest_text(pkg)
  expect_equal(utils::tail(grep("^Resource:", txt, value = TRUE), 1L), "Resource: last")
  unlink(res_dir(pkg, "last"), recursive = TRUE)
  before <- manifest_bytes(pkg)
  expect_error(manifest_quiet(pkg), class = "projectData.arrow_stale_manifest")
  expect_equal(manifest_bytes(pkg), before)
  res <- manifest_quiet(pkg, prune_stale = TRUE)
  expect_equal(res$status[res$resource == "last"], "removed")
  expect_equal(grep("^Resource:", manifest_text(pkg), value = TRUE), "Resource: keep")
  expect_true(all(c("Loader: projectData.arrow::dataset", "RecordedClass: Dataset") %in% manifest_text(pkg)))

  # With the only record gone, the manifest file is removed rather than left empty.
  unlink(res_dir(pkg, "keep"), recursive = TRUE)
  manifest_quiet(pkg, prune_stale = TRUE)
  expect_false(file.exists(file.path(pkg, "inst/projectData/manifest.dcf")))
})

test_that("pruning does not remove records that are not stale records of this adapter", {
  pkg <- new_pkg()
  save_quiet(df, "a", package_dir = pkg)
  path <- file.path(pkg, "inst/projectData/manifest.dcf")
  writeLines(c(
    readLines(path), "",
    # Our loader, but pointing somewhere other than its own resource directory.
    "Resource: custom", "Loader: projectData.arrow::dataset", "Source: extdata/elsewhere", "Objects: custom",
    "",
    "Resource: gone", "Loader: someone::else", "Source: extdata/gone.pdarrow", "Objects: gone"
  ), path)
  bytes <- manifest_bytes(pkg)
  res <- manifest_quiet(pkg, prune_stale = TRUE)
  expect_false("removed" %in% res$status)
  expect_equal(manifest_bytes(pkg), bytes)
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

# ---- a damaged resource is not a missing one ------------------------------------

manifest_bytes <- function(pkg) readBin(file.path(pkg, "inst/projectData/manifest.dcf"), "raw", 1e5)

# Saves `names`, titles the record of "kept", then removes only kept's metadata marker.
damaged_pkg <- function(names = "kept", env = parent.frame()) {
  pkg <- new_pkg(env = env)
  for (n in names) save_quiet(df, n, package_dir = pkg)
  path <- file.path(pkg, "inst/projectData/manifest.dcf")
  txt <- readLines(path)
  at <- match("Source: extdata/kept.pdarrow", txt)
  writeLines(append(txt, "Title: Hand written title", after = at), path)
  file.remove(file.path(res_dir(pkg, "kept"), "pdarrow.dcf"))
  pkg
}

expect_damaged_intact <- function(pkg) {
  expect_true("Title: Hand written title" %in% manifest_text(pkg))
  expect_true(dir.exists(file.path(res_dir(pkg, "kept"), "payload")))
  expect_true(file.exists(file.path(pkg, "data", "kept.rda")))
}

test_that("a resource missing only its marker keeps its record under defaults and prune_stale", {
  pkg <- damaged_pkg()
  before <- manifest_bytes(pkg)
  for (prune in c(FALSE, TRUE)) {
    w <- expect_warning(res <- manifest_quiet(pkg, prune_stale = prune), class = "projectData.arrow_skipped")
    expect_match(conditionMessage(w), "kept: it has no pdarrow.dcf marker", fixed = TRUE)
    expect_equal(res$status, "skipped")
    expect_false(attr(res, "written"))
    expect_identical(manifest_bytes(pkg), before)
    expect_damaged_intact(pkg)
  }
})

test_that("pruning removes a genuinely missing resource but keeps the damaged one's record", {
  marker_cases <- list(
    missing = NULL,
    invalid = c("Marker: not-an-arrow-marker", "MarkerVersion: 1")
  )
  expected_detail <- c(missing = "it has no pdarrow.dcf marker", invalid = "is not a projectData.arrow marker")
  record <- function(pkg, id) {
    txt <- manifest_text(pkg)
    start <- which(txt == paste0("Resource: ", id))
    txt[start:(start + which(c(txt[start:length(txt)], "") == "")[1L] - 2L)]
  }
  for (case in names(marker_cases)) {
    pkg <- damaged_pkg(c("kept", "gone"))
    marker <- file.path(res_dir(pkg, "kept"), "pdarrow.dcf")
    if (!is.null(marker_cases[[case]])) writeLines(marker_cases[[case]], marker)
    unlink(res_dir(pkg, "gone"), recursive = TRUE)
    kept_files <- function() {
      fingerprint(file.path(pkg, "inst", "extdata"))[, c("path", "md5")] |>
        subset(startsWith(path, "kept.pdarrow"))
    }
    placeholder <- file.path(pkg, "data", "kept.rda")
    files_before <- kept_files()
    placeholder_before <- unname(tools::md5sum(placeholder))
    manifest_before <- manifest_bytes(pkg)
    kept_record <- record(pkg, "kept")
    expect_true("Title: Hand written title" %in% kept_record, info = case)

    expect_error(suppressWarnings(manifest_quiet(pkg)), class = "projectData.arrow_stale_manifest")
    expect_identical(manifest_bytes(pkg), manifest_before)

    w <- expect_warning(res <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
    expect_match(conditionMessage(w), paste0("kept: .*", expected_detail[[case]]), info = case)
    expect_equal(res$status[res$resource == "gone"], "removed", info = case)
    expect_equal(res$status[res$resource == "kept"], "skipped", info = case)
    expect_true(attr(res, "written"))
    expect_false("Resource: gone" %in% manifest_text(pkg))
    expect_identical(record(pkg, "kept"), kept_record)
    expect_identical(kept_files(), files_before)
    expect_identical(unname(tools::md5sum(placeholder)), placeholder_before)
    expect_equal(file.exists(marker), !is.null(marker_cases[[case]]), info = case)
    expect_damaged_intact(pkg)

    after_first <- manifest_bytes(pkg)
    expect_warning(res2 <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
    expect_false(attr(res2, "written"))
    expect_false(any(res2$status %in% c("added", "updated", "removed")))
    expect_identical(manifest_bytes(pkg), after_first)
  }
})

# ---- caller-registered loaders survive manifest writes ----------------------------

# Registers a custom projectData.arrow::dataset loader that records every validated
# resource, can be told to fail, and otherwise delegates to the normal validator.
# projectData.arrow::table is left unregistered. Both are removed when `env` ends.
register_custom_dataset <- function(env = parent.frame()) {
  ids <- projectData.arrow:::loader_ids
  skip_if(any(ids %in% projectData::data_loaders()$id), "an Arrow loader is already registered")
  normal <- projectData_loaders()[[1L]]
  seen <- new.env()
  seen$resources <- character()
  seen$fail <- FALSE
  loader <- projectData::data_loader(
    id = ids[["dataset"]], open = normal$open, discover = normal$discover,
    validate = function(descriptor, root, context) {
      seen$resources <- c(seen$resources, descriptor$resource)
      if (seen$fail) return("forced validation failure")
      normal$validate(descriptor, root, context)
    },
    storage = "disk-backed", needs_work_dir = FALSE
  )
  projectData::data_loader_add(loader)
  withr::defer(for (id in intersect(ids, projectData::data_loaders()$id)) projectData::data_loader_remove(id), envir = env)
  seen
}

# A new validation call on a healthy package, to show the custom validator still runs.
expect_custom_validator_still_runs <- function(seen) {
  healthy <- new_pkg()
  save_quiet(df, "probe", package_dir = healthy)
  seen$resources <- character()
  projectData::data_manifest_validate(file.path(healthy, "inst/projectData/manifest.dcf"), root = healthy)
  expect_equal(seen$resources, "probe")
}

expect_registry_restored <- function(seen) {
  ids <- projectData::data_loaders()$id
  expect_true("projectData.arrow::dataset" %in% ids)
  expect_false("projectData.arrow::table" %in% ids)
  expect_custom_validator_still_runs(seen)
}

test_that("a successful write uses the caller's validator and leaves the registry as found", {
  pkg <- new_pkg()
  save_quiet(df, "a", package_dir = pkg)
  seen <- register_custom_dataset()
  res <- save_quiet(df, "b", package_dir = pkg)
  expect_equal(res$manifest_status, "added")
  expect_setequal(seen$resources, c("a", "b"))
  expect_registry_restored(seen)

  # The table loader is absent, so it is added only for the write.
  seen$resources <- character()
  save_quiet(arrow::as_arrow_table(df), "tbl", package_dir = pkg, access = "table")
  expect_setequal(seen$resources, c("a", "b"))
  expect_true("Loader: projectData.arrow::table" %in% manifest_text(pkg))
  expect_registry_restored(seen)
})

test_that("a write that fails after validation starts leaves the registry as found", {
  pkg <- new_pkg()
  save_quiet(df, "a", package_dir = pkg)
  seen <- register_custom_dataset()
  seen$fail <- TRUE
  before <- fingerprint(pkg)
  expect_error(save_quiet(df, "b", package_dir = pkg), class = "projectData.arrow_manifest_error")
  expect_true(length(seen$resources) > 0L)
  expect_equal(fingerprint(pkg), before)
  seen$fail <- FALSE
  expect_registry_restored(seen)
})

test_that("mixed pruning waives only the kept record and still validates healthy ones", {
  pkg <- damaged_pkg(c("kept", "gone", "ok"))
  unlink(res_dir(pkg, "gone"), recursive = TRUE)
  record <- function() {
    txt <- manifest_text(pkg)
    start <- which(txt == "Resource: kept")
    txt[start:(start + which(txt[start:length(txt)] == "")[1L] - 2L)]
  }
  kept_before <- record()
  seen <- register_custom_dataset()
  expect_warning(res <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
  expect_equal(res$status[res$resource == "gone"], "removed")
  expect_equal(res$status[res$resource == "kept"], "skipped")
  expect_true("ok" %in% seen$resources)
  expect_false("kept" %in% seen$resources)
  expect_identical(record(), kept_before)
  expect_false("Resource: gone" %in% manifest_text(pkg))
  expect_damaged_intact(pkg)
  expect_registry_restored(seen)

  first <- manifest_bytes(pkg)
  expect_warning(res2 <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
  expect_false(attr(res2, "written"))
  expect_identical(manifest_bytes(pkg), first)

  # The waiver was local to that write: the damaged record is validated again.
  seen$resources <- character()
  expect_error(
    projectData::data_manifest_validate(file.path(pkg, "inst/projectData/manifest.dcf"), root = pkg),
    "kept"
  )
  expect_true("kept" %in% seen$resources)
})

# ---- hand-edited DCF formatting survives pruning ----------------------------------

# Lines of the record whose Resource is `id`, found with DCF rules: records end at
# blank or whitespace-only lines and Resource is whatever read.dcf() parses.
dcf_record_lines <- function(txt, id) {
  blocks <- split(txt, cumsum(grepl("^[[:blank:]]*$", txt)))
  blocks <- lapply(blocks, function(b) b[!grepl("^[[:blank:]]*$", b)])
  hit <- vapply(blocks, function(b) {
    if (!length(b)) return(FALSE)
    con <- textConnection(b)
    on.exit(close(con))
    r <- read.dcf(con, fields = "Resource")[1L, "Resource"]
    identical(unname(r), id)
  }, NA)
  stopifnot(sum(hit) == 1L)
  unname(blocks[[which(hit)]])
}

test_that("the DCF record helper finds records with nonstandard spacing", {
  txt <- c("ManifestVersion: 1", " \t", "Resource:  a", "Title: x", "  more", "", "Resource:\tb", "Loader: y")
  expect_equal(dcf_record_lines(txt, "a"), c("Resource:  a", "Title: x", "  more"))
  expect_equal(dcf_record_lines(txt, "b"), c("Resource:\tb", "Loader: y"))
})

prune_variations <- local({
  variations <- list(
    two_spaces = function(txt) sub("^Resource: ", "Resource:  ", txt),
    tab = function(txt) sub("^Resource: ", "Resource:\t", txt),
    whitespace_separator = function(txt) {
      at <- which(txt == "Resource: gone")
      txt[at - 1L] <- " \t "
      txt
    }
  )
  variations
})

for (case in names(prune_variations)) local({
  case <- case
  test_that(paste("pruning preserves a retained record in a hand-edited manifest:", case), {
    pkg <- damaged_pkg(c("kept", "gone"))
    unlink(res_dir(pkg, "gone"), recursive = TRUE)
    path <- file.path(pkg, "inst/projectData/manifest.dcf")
    writeLines(prune_variations[[case]](readLines(path)), path)

    parsed <- read.dcf(path)
    expect_setequal(stats::na.omit(parsed[, "Resource"]), c("kept", "gone"))
    input <- dcf_record_lines(manifest_text(pkg), "kept")
    expect_true("Title: Hand written title" %in% input, info = case)

    expect_warning(res <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
    expect_equal(res$status[res$resource == "gone"], "removed", info = case)
    expect_equal(res$status[res$resource == "kept"], "skipped", info = case)
    expect_true(attr(res, "written"), info = case)
    expect_equal(stats::na.omit(read.dcf(path)[, "Resource"]), "kept", ignore_attr = TRUE, info = case)
    expect_identical(dcf_record_lines(manifest_text(pkg), "kept"), input)

    first <- manifest_bytes(pkg)
    expect_warning(res2 <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
    expect_false(attr(res2, "written"), info = case)
    expect_identical(manifest_bytes(pkg), first)
  })
})

# ---- the whole candidate is validated before it replaces the manifest -----------------

stage_leftovers <- function(pkg) {
  list.files(pkg, pattern = paste0("^\\Q", projectData.arrow:::stage_prefix, "\\E"), all.files = TRUE)
}

# Edits the manifest in place; `kept` is damaged and `gone` is stale, so pruning
# would otherwise write a new manifest.
invalid_retained_pkg <- function(edit, names = c("kept", "gone"), env = parent.frame()) {
  pkg <- damaged_pkg(names, env = env)
  unlink(res_dir(pkg, "gone"), recursive = TRUE)
  path <- file.path(pkg, "inst/projectData/manifest.dcf")
  writeLines(edit(readLines(path)), path)
  pkg
}

expect_prune_refused <- function(pkg, diagnostic) {
  before <- fingerprint(pkg)
  bytes <- manifest_bytes(pkg)
  err <- expect_error(
    suppressWarnings(manifest_quiet(pkg, prune_stale = TRUE)),
    class = "projectData.arrow_manifest_error"
  )
  expect_match(conditionMessage(err), diagnostic, fixed = TRUE)
  expect_identical(manifest_bytes(pkg), bytes)
  expect_equal(fingerprint(pkg), before)
  expect_identical(stage_leftovers(pkg), character())
  expect_true("Resource: gone" %in% manifest_text(pkg))
  expect_damaged_intact(pkg)
}

test_that("pruning refuses a retained record whose Options repeat a key", {
  pkg <- invalid_retained_pkg(function(txt) append(txt, "Options: x=1;x=2", after = match("Source: extdata/kept.pdarrow", txt)))
  expect_prune_refused(pkg, "duplicate Options key(s) 'x'")
})

test_that("pruning refuses a retained record whose object name another record declares", {
  pkg <- invalid_retained_pkg(function(txt) {
    c(txt, "", "Resource: other", "Loader: other.pkg::loader", "Objects: kept")
  })
  # Valid without the retained record: `other` alone owns `kept`.
  alone <- withr::local_tempfile(fileext = ".dcf")
  writeLines(c("ManifestVersion: 1", "", "Resource: other", "Loader: other.pkg::loader", "Objects: kept"), alone)
  expect_no_error(projectData::data_manifest_validate(alone, root = pkg))
  expect_prune_refused(pkg, "kept")
})

test_that("a retained record is checked against the whole manifest, then kept verbatim", {
  pkg <- invalid_retained_pkg(function(txt) {
    c(txt, "", "Resource: other", "Loader: other.pkg::loader", "Objects: other_obj")
  }, names = c("kept", "gone", "ok"))
  seen <- register_custom_dataset()
  before <- dcf_record_lines(manifest_text(pkg), "kept")
  expect_warning(manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
  expect_identical(dcf_record_lines(manifest_text(pkg), "kept"), before)
  expect_true("ok" %in% seen$resources)
  expect_false("kept" %in% seen$resources)
})

# ---- a retained record keeps the Resource/Source/Objects rules ------------------------

# Rewrites the Objects field of the `kept` record to `alias`.
alias_objects <- function(txt) {
  start <- match("Resource: kept", txt)
  at <- start + grep("^Objects:", txt[start:length(txt)])[[1L]] - 1L
  txt[at] <- "Objects: alias"
  txt
}

test_that("pruning refuses a retained record whose Objects differ from its resource", {
  pkg <- invalid_retained_pkg(alias_objects, names = c("kept", "gone", "ok"))
  seen <- register_custom_dataset()
  err <- expect_error(
    suppressWarnings(manifest_quiet(pkg, prune_stale = TRUE)),
    class = "projectData.arrow_manifest_error"
  )
  expect_match(conditionMessage(err), "resource 'kept': Objects must be exactly 'kept'", fixed = TRUE)
  expect_true("Objects: alias" %in% manifest_text(pkg))
  expect_prune_refused(pkg, "Objects must be exactly 'kept'")
})

test_that("check_descriptor_fields applies the Source and Resource rules", {
  ok <- list(resource = "a", source = "extdata/a.pdarrow", objects = "a")
  expect_true(check_descriptor_fields(ok))
  expect_match(check_descriptor_fields(modifyList(ok, list(source = "../a.pdarrow"))), "Source must be")
  expect_match(check_descriptor_fields(modifyList(ok, list(resource = "b"))), "Resource must be 'a'")
  expect_match(check_descriptor_fields(modifyList(ok, list(objects = c("a", "b")))), "Objects must be exactly 'a'")
})

test_that("mixed pruning respects the last Loader and runs only the healthy validator once", {
  pkg <- invalid_retained_pkg(function(txt) {
    append(txt, "Loader: projectData.arrow::waived", after = match("Resource: kept", txt))
  }, names = c("kept", "gone", "ok"))
  seen <- register_custom_dataset()
  sentinel_calls <- 0L
  sentinel <- projectData::data_loader(
    id = "projectData.arrow::waived", open = function(descriptor, paths, context) list(),
    validate = function(descriptor, root, context) {
      sentinel_calls <<- sentinel_calls + 1L
      TRUE
    },
    storage = "memory", needs_work_dir = FALSE
  )
  projectData::data_loader_add(sentinel)
  withr::defer(try(projectData::data_loader_remove("projectData.arrow::waived"), silent = TRUE))
  registered <- projectData::data_loaders()
  before <- dcf_record_lines(manifest_text(pkg), "kept")
  expect_identical(grep("^Loader:", before, value = TRUE),
                   c("Loader: projectData.arrow::waived", "Loader: projectData.arrow::dataset"))

  expect_warning(res <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
  expect_equal(res$status[res$resource == "gone"], "removed")
  expect_equal(res$status[res$resource == "kept"], "skipped")
  expect_identical(seen$resources, "ok")
  expect_identical(sentinel_calls, 0L)
  expect_identical(projectData::data_loaders(), registered)
  expect_identical(dcf_record_lines(manifest_text(pkg), "kept"), before)
  expect_false("Resource: gone" %in% manifest_text(pkg))

  first <- manifest_bytes(pkg)
  expect_warning(res2 <- manifest_quiet(pkg, prune_stale = TRUE), class = "projectData.arrow_skipped")
  expect_false(attr(res2, "written"))
  expect_identical(manifest_bytes(pkg), first)
  expect_identical(sentinel_calls, 0L)
})

# ---- HelpTopic ---------------------------------------------------------------

help_topic_lines <- function(pkg) grep("^HelpTopic:", manifest_text(pkg), value = TRUE)

test_that("a new Dataset or Table resource gets its object name as HelpTopic, before any Rd exists", {
  pkg <- new_pkg()
  save_quiet(df, "psms", package_dir = pkg)
  save_quiet(arrow::as_arrow_table(df), "tbl", package_dir = pkg, access = "table")
  expect_false(dir.exists(file.path(pkg, "man")))
  expect_equal(help_topic_lines(pkg), c("HelpTopic: psms", "HelpTopic: tbl"))
})

test_that("reconciliation repairs a missing topic, keeps custom topics, Titles and other adapters", {
  pkg <- new_pkg()
  save_quiet(df, "psms", package_dir = pkg)
  save_quiet(df, "other", package_dir = pkg)
  path <- file.path(pkg, "inst", "projectData", "manifest.dcf")
  txt <- readLines(path)
  txt <- txt[txt != "HelpTopic: psms"]
  txt <- sub("^HelpTopic: other$", "HelpTopic: custom_page", txt)
  writeLines("x", file.path(pkg, "inst", "extdata", "seu.rds"))
  txt <- c(txt, "", "Resource: seu", "Loader: projectData.Seurat::seurat", "Source: extdata/seu.rds",
           "Objects: seu", "Title: Hand written title", "AdapterPackage: projectData.Seurat")
  writeLines(txt, path)
  res <- manifest_quiet(pkg)
  expect_equal(res$status[res$resource == "psms"], "updated")
  after <- manifest_text(pkg)
  expect_true(all(c("HelpTopic: psms", "HelpTopic: custom_page", "Title: Hand written title") %in% after))
  expect_false("HelpTopic: seu" %in% after)
  before <- readBin(path, "raw", 1e5)
  manifest_quiet(pkg)
  expect_identical(readBin(path, "raw", 1e5), before)
})

test_that("the default topic resolves to the installed help page without opening the resource", {
  skip_if_not_installed("callr")
  work <- withr::local_tempdir()
  lib <- file.path(work, "lib")
  src <- demo$demo_source_package(work, "helpFixture")
  suppressMessages(save_arrow_dataset(df, "psms", package_dir = src))
  dir.create(file.path(src, "man"))
  writeLines(c("\\name{psms}", "\\alias{psms}", "\\docType{data}", "\\title{Fixture psms}",
               "\\description{Fixture.}", "\\keyword{datasets}"), file.path(src, "man", "psms.Rd"))
  # Start from an older manifest that lacks the topic, then repair it in the source tree.
  path <- file.path(src, "inst", "projectData", "manifest.dcf")
  writeLines(setdiff(readLines(path), "HelpTopic: psms"), path)
  manifest_quiet(src)
  dir.create(lib)
  out <- suppressWarnings(system2(file.path(R.home("bin"), "R"),
    c("CMD", "INSTALL", "--no-test-load", paste0("--library=", shQuote(lib)), shQuote(src)),
    stdout = TRUE, stderr = TRUE))
  expect_null(attr(out, "status"))
  res <- fresh(lib, function() {
    projectData::data_config(messages = FALSE)
    projectData::data_attach("helpFixture")
    info <- projectData::data_info("psms", collection = "helpFixture")
    via_data_help <- projectData::data_help("psms", collection = "helpFixture")
    via_utils <- utils::help("psms", package = "helpFixture")
    list(topic = info$help_topic, same = identical(as.character(via_data_help), as.character(via_utils)),
         n = length(via_utils),
         state = projectData::data_catalog()$state[projectData::data_catalog()$exposed_name == "psms"],
         arrow_loaded = isNamespaceLoaded("arrow"))
  }, adapter = FALSE)
  expect_equal(res$topic, "psms")
  expect_equal(res$n, 1L)
  expect_true(res$same)
  expect_equal(res$state, "unopened")
  expect_false(res$arrow_loaded)
})
