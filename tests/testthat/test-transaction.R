df <- fixture_df()

with_fault <- function(at, code) {
  withr::local_options(projectData.arrow.fault = list(at = at, mode = "error"))
  code
}

leftovers <- function(pkg) {
  list.files(pkg, all.files = TRUE, no.. = TRUE, pattern = "^\\.projectData\\.arrow-")
}

test_that("a failed overwrite restores every affected file", {
  pkg <- new_pkg()
  save_quiet(df, "psms", package_dir = pkg, partitioning = "charge")
  save_quiet(df, "other", package_dir = pkg)
  before <- fingerprint(pkg)
  for (at in c("after_place", "after_candidate", "before_commit")) {
    withr::local_options(projectData.arrow.fault = list(at = at, mode = "error"))
    expect_error(save_quiet(df[1:2, ], "psms", package_dir = pkg, overwrite = TRUE, access = "table"),
                 "Injected fault")
    expect_equal(fingerprint(pkg), before)
    expect_equal(leftovers(pkg), character())
  }
  withr::local_options(projectData.arrow.fault = NULL)
  expect_equal(nrow(collect_any(open_saved(pkg, "psms"))), nrow(df))
})

test_that("a failed first save removes directories it created", {
  pkg <- new_pkg()
  before <- fingerprint(pkg)
  with_fault("after_candidate", expect_error(save_quiet(df, "psms", package_dir = pkg), "Injected fault"))
  expect_equal(fingerprint(pkg), before)
  expect_false(dir.exists(file.path(pkg, "inst")))
  expect_false(dir.exists(file.path(pkg, "data")))
})

test_that("a manifest the writer rejects rolls the save back", {
  pkg <- new_pkg()
  dir.create(file.path(pkg, "inst", "projectData"), recursive = TRUE)
  writeLines(c("ManifestVersion: 1", "", "Resource: broken", "Loader: x::y", "Source: ../outside", "Objects: broken"),
             file.path(pkg, "inst/projectData/manifest.dcf"))
  before <- fingerprint(pkg)
  expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_manifest_error")
  expect_equal(fingerprint(pkg), before)
  expect_equal(leftovers(pkg), character())
})

test_that("a writer that exits abruptly is rolled back by the next writer to a coherent previous state", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  save_quiet(df, "psms", package_dir = pkg)
  before <- fingerprint(pkg)
  for (at in c("after_place", "after_candidate")) {
    died <- tryCatch({
      callr::r(function(pkg, at) {
        src <- Sys.getenv("PDARROW_SRC")
        if (nzchar(src)) pkgload::load_all(src, quiet = TRUE) else library(projectData.arrow)
        options(projectData.arrow.fault = list(at = at, mode = "exit"))
        suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE,
                                            access = "table"))
      }, list(pkg, at), libpath = .libPaths(), env = child_env(), show = FALSE)
      FALSE
    }, error = function(e) TRUE)
    expect_true(died)
    expect_true(length(leftovers(pkg)) > 0L)
    # Retrying from a different entry point resolves the interrupted transaction first.
    msgs <- capture_messages(write_arrow_manifest(pkg))
    expect_match(msgs, "rolled back an interrupted save", all = FALSE)
    expect_equal(fingerprint(pkg), before)
    expect_equal(leftovers(pkg), character())
  }
  save_quiet(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE)
  expect_equal(names(open_saved(pkg, "psms")), "x")
})

sibling_manifest <- function(pkg) {
  dir.create(file.path(pkg, "inst", "extdata", "cells"), recursive = TRUE)
  dir.create(file.path(pkg, "inst", "projectData"))
  dir.create(file.path(pkg, "data"))
  cells <- "cells"
  save(cells, file = file.path(pkg, "data", "cells.rda"))
  writeLines(c(
    "ManifestVersion: 1", "",
    "Resource: cells", "Loader: projectData.Seurat::seurat", "Source: extdata/cells", "Objects: cells",
    "Title: Hand written title", "AdapterPackage: projectData.Seurat"
  ), file.path(pkg, "inst/projectData/manifest.dcf"))
}

# Starts an independent R process running `body(pkg)` against the same package
# source as the test, loading the working tree or the installed adapter.
start_writer <- function(pkg, body, args = list()) {
  callr::r_bg(function(pkg, body, args) {
    src <- Sys.getenv("PDARROW_SRC")
    if (nzchar(src)) pkgload::load_all(src, quiet = TRUE) else library(projectData.arrow)
    do.call(body, c(list(pkg), args))
  }, list(pkg, body, args), libpath = .libPaths(), env = child_env())
}

wait_for <- function(path, procs = list(), timeout = 120) {
  deadline <- Sys.time() + timeout
  while (!file.exists(path)) {
    if (Sys.time() > deadline) return(FALSE)
    if (length(procs) && !any(vapply(procs, function(p) p$is_alive(), NA))) return(file.exists(path))
    Sys.sleep(0.05)
  }
  TRUE
}

test_that("a writer terminated mid-transaction is rolled back to one coherent previous version", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  sibling_manifest(pkg)
  save_quiet(df, "psms", package_dir = pkg)
  before <- fingerprint(pkg)
  for (at in c("after_place", "after_candidate")) {
    signal <- tempfile("signal-")
    p <- start_writer(pkg, function(pkg, at, signal) {
      options(projectData.arrow.fault = list(at = at, mode = "hang", signal = signal))
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE,
                                          access = "table"))
    }, list(at, signal))
    reached <- wait_for(signal, list(p))
    if (!reached) {
      p$kill()
      fail(paste0("the writer never reached '", at, "': ", paste(utils::tail(p$read_all_error(), 5L), collapse = " ")))
    }
    expect_true(p$is_alive())
    # Mid-transaction the package is visibly in flux, with a lock and a staging directory.
    expect_true(length(leftovers(pkg)) > 0L)
    p$kill()
    p$wait(30000)
    expect_false(p$is_alive())

    msgs <- capture_messages(write_arrow_manifest(pkg))
    expect_match(msgs, "rolled back an interrupted save", all = FALSE)
    expect_equal(leftovers(pkg), character())
    expect_equal(fingerprint(pkg), before)
    # Payload, placeholder and manifest agree on the previous version.
    expect_equal(names(open_saved(pkg, "psms")), names(df))
    expect_true(projectData.arrow:::is_our_placeholder(file.path(pkg, "data", "psms.rda"), "psms"))
    txt <- manifest_text(pkg)
    expect_true(all(c("Resource: cells", "Title: Hand written title", "Resource: psms",
                      "RecordedClass: Dataset") %in% txt))
  }
  save_quiet(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE)
  expect_equal(names(open_saved(pkg, "psms")), "x")
  expect_true("Title: Hand written title" %in% manifest_text(pkg))
})

test_that("concurrent writers released together are serialized and every save is registered", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  sibling_manifest(pkg)
  go <- tempfile("go-")
  names_ <- c("n1", "n2", "n3", "n4")
  procs <- lapply(names_, function(nm) {
    start_writer(pkg, function(pkg, nm, go) {
      # Barrier: every writer is up before any starts, so they genuinely contend for the lock.
      deadline <- Sys.time() + 60
      while (!file.exists(go) && Sys.time() < deadline) Sys.sleep(0.01)
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3, nm = nm), nm, package_dir = pkg))
      TRUE
    }, list(nm, go))
  })
  Sys.sleep(0.5)
  file.create(go)
  for (p in procs) p$wait(120000)
  expect_false(any(vapply(procs, function(p) p$is_alive(), NA)))
  expect_true(all(vapply(procs, function(p) isTRUE(p$get_result()), NA)))
  txt <- manifest_text(pkg)
  expect_equal(sort(sub("^Resource: ", "", grep("^Resource: ", txt, value = TRUE))), sort(c("cells", names_)))
  expect_true("Title: Hand written title" %in% txt)
  expect_equal(leftovers(pkg), character())
  expect_true(all(file.exists(file.path(pkg, "data", paste0(names_, ".rda")))))
  for (nm in names_) expect_equal(collect_any(open_saved(pkg, nm))$nm, rep(nm, 3L))
})

test_that("a live lock is respected and a dead owner's lock is broken", {
  pkg <- new_pkg()
  root <- normalizePath(pkg)
  lock <- file.path(root, ".projectData.arrow-lock")
  dir.create(lock)
  writeLines(as.character(Sys.getpid()), file.path(lock, "owner"))
  withr::local_options(projectData.arrow.lock_timeout = 0.3)
  expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_lock_error")
  writeLines("999999999", file.path(lock, "owner"))
  expect_no_error(save_quiet(df, "psms", package_dir = pkg))
  expect_false(dir.exists(lock))
})
