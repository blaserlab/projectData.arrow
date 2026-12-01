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

test_that("a killed writer is rolled back by the next writer to a coherent previous state", {
  skip_on_os("windows")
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

test_that("concurrent writers are serialized and every save is registered", {
  skip_on_os("windows")
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  procs <- lapply(c("n1", "n2", "n3", "n4"), function(nm) {
    callr::r_bg(function(pkg, nm) {
      src <- Sys.getenv("PDARROW_SRC")
        if (nzchar(src)) pkgload::load_all(src, quiet = TRUE) else library(projectData.arrow)
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3, nm = nm), nm, package_dir = pkg))
      TRUE
    }, list(pkg, nm), libpath = .libPaths(), env = child_env())
  })
  for (p in procs) p$wait(120000)
  expect_true(all(vapply(procs, function(p) isTRUE(p$get_result()), NA)))
  txt <- readLines(file.path(pkg, "inst/projectData/manifest.dcf"))
  expect_equal(sort(sub("^Resource: ", "", grep("^Resource: ", txt, value = TRUE))), c("n1", "n2", "n3", "n4"))
  expect_equal(leftovers(pkg), character())
  expect_false(any(is.na(file.size(file.path(pkg, "data", paste0(c("n1", "n2", "n3", "n4"), ".rda"))))))
})

test_that("a live lock is respected and a dead owner's lock is broken", {
  pkg <- new_pkg()
  root <- normalizePath(pkg)
  lock <- file.path(root, ".projectData.arrow-lock")
  dir.create(lock)
  writeLines(as.character(Sys.getpid()), file.path(lock, "owner"))
  withr::local_options(projectData.arrow.lock_timeout = 0.3)
  expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_lock_error")
  skip_on_os("windows")
  writeLines("999999999", file.path(lock, "owner"))
  expect_no_error(save_quiet(df, "psms", package_dir = pkg))
  expect_false(dir.exists(lock))
})
