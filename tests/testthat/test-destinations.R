df <- fixture_df()

link_rels <- c("data", "inst", "inst/extdata", "inst/projectData")

# An external directory holding a sentinel file, outside any package.
new_external <- function(env = parent.frame()) {
  ext <- withr::local_tempdir(.local_envir = env)
  writeLines("outside", file.path(ext, "keep.txt"))
  ext
}

# Replaces `pkg`/`rel` with a directory link to `ext`. Existing contents move to `ext`.
link_into <- function(pkg, rel, ext, env = parent.frame()) {
  full <- file.path(pkg, rel)
  if (dir.exists(full)) {
    kids <- list.files(full, full.names = TRUE, all.files = TRUE, no.. = TRUE)
    file.copy(kids, ext, recursive = TRUE)
    unlink(full, recursive = TRUE)
  } else {
    dir.create(dirname(full), recursive = TRUE, showWarnings = FALSE)
  }
  stopifnot(local_dir_link(ext, full, env = env))
  invisible(full)
}

# A call must be refused with the offending package-relative path named, before
# anything changes, with the lock released and no unfinished transaction.
expect_refused <- function(pkg, ext, call, through) {
  pkg_before <- fingerprint(pkg)
  ext_before <- fingerprint(ext)
  err <- expect_error(call, class = "projectData.arrow_unsafe_destination")
  expect_match(conditionMessage(err), paste0("'", through, "'"), fixed = TRUE)
  expect_equal(fingerprint(pkg), pkg_before)
  expect_equal(fingerprint(ext), ext_before)
  expect_identical(leftovers(pkg), character())
  expect_no_error(projectData.arrow:::release_lock(projectData.arrow:::acquire_lock(real_root(pkg), timeout = 0)))
}

real_root <- function(pkg) normalizePath(pkg, winslash = "/")

test_that("a first save is refused when a final destination lies below a linked directory", {
  skip_if_no_dir_links()
  for (rel in link_rels) {
    pkg <- new_pkg()
    ext <- new_external()
    link_into(pkg, rel, ext)
    expect_refused(pkg, ext, save_quiet(df, "psms", package_dir = pkg), through = rel)
  }
})

test_that("a link that guards only the last destination rejects before payload or placeholder change", {
  skip_if_no_dir_links()
  pkg <- new_pkg()
  ext <- new_external()
  link_into(pkg, "inst/projectData", ext)
  expect_refused(pkg, ext, save_quiet(df, "psms", package_dir = pkg), through = "inst/projectData")
  expect_false(dir.exists(res_dir(pkg, "psms")))
  expect_false(dir.exists(file.path(pkg, "data")))
})

test_that("an overwrite is refused when an existing destination is reached through a link", {
  skip_if_no_dir_links()
  for (rel in link_rels) {
    pkg <- new_pkg()
    save_quiet(df, "psms", package_dir = pkg)
    ext <- new_external()
    link_into(pkg, rel, ext)
    expect_refused(pkg, ext, save_quiet(df, "psms", package_dir = pkg, overwrite = TRUE), through = rel)
  }
})

test_that("manifest reconciliation is refused for a linked manifest location when it would create the manifest", {
  skip_if_no_dir_links()
  for (rel in c("inst", "inst/projectData")) {
    pkg <- new_pkg()
    save_quiet(df, "psms", package_dir = pkg)
    unlink(file.path(pkg, "inst", "projectData"), recursive = TRUE)
    ext <- new_external()
    link_into(pkg, rel, ext)
    expect_refused(pkg, ext, manifest_quiet(package_dir = pkg), through = rel)
  }
})

test_that("manifest reconciliation is refused when it would replace a manifest in a linked directory", {
  skip_if_no_dir_links()
  pkg <- new_pkg()
  save_quiet(df, "a", package_dir = pkg)
  one <- manifest_text(pkg)
  save_quiet(df, "b", package_dir = pkg)
  writeLines(one, file.path(pkg, "inst", "projectData", "manifest.dcf"))
  ext <- new_external()
  link_into(pkg, "inst/projectData", ext)
  expect_refused(pkg, ext, manifest_quiet(package_dir = pkg), through = "inst/projectData")
})

test_that("manifest reconciliation is refused when pruning the last record would remove a linked manifest", {
  skip_if_no_dir_links()
  pkg <- new_pkg()
  save_quiet(df, "psms", package_dir = pkg)
  unlink(res_dir(pkg, "psms"), recursive = TRUE)
  ext <- new_external()
  link_into(pkg, "inst/projectData", ext)
  expect_refused(pkg, ext, manifest_quiet(package_dir = pkg, prune_stale = TRUE), through = "inst/projectData")
  expect_true(file.exists(file.path(ext, "manifest.dcf")))
})

test_that("dangling links on a destination path are refused and named", {
  skip_if_no_file_links()
  skip_on_os("windows")
  gone <- file.path(withr::local_tempdir(), "nowhere")
  for (rel in c("data", "inst/extdata", "inst/projectData")) {
    pkg <- new_pkg()
    ext <- new_external()
    full <- file.path(pkg, rel)
    dir.create(dirname(full), recursive = TRUE, showWarnings = FALSE)
    file.symlink(gone, full)
    expect_refused(pkg, ext, save_quiet(df, "psms", package_dir = pkg), through = rel)
  }
  for (rel in c("data/psms.rda", "inst/extdata/psms.pdarrow")) {
    pkg <- new_pkg()
    ext <- new_external()
    full <- file.path(pkg, rel)
    dir.create(dirname(full), recursive = TRUE, showWarnings = FALSE)
    file.symlink(gone, full)
    expect_refused(pkg, ext, save_quiet(df, "psms", package_dir = pkg), through = rel)
  }
  pkg <- new_pkg()
  save_quiet(df, "psms", package_dir = pkg)
  unlink(file.path(pkg, "inst", "projectData"), recursive = TRUE)
  file.symlink(gone, file.path(pkg, "inst", "projectData"))
  expect_refused(pkg, new_external(), manifest_quiet(package_dir = pkg), through = "inst/projectData")
})

test_that("a first save creates missing directories inside the package", {
  pkg <- new_pkg()
  save_quiet(df, "psms", package_dir = pkg)
  expect_true(dir.exists(res_dir(pkg, "psms")))
  expect_true(file.exists(file.path(pkg, "data", "psms.rda")))
  expect_true(file.exists(file.path(pkg, "inst", "projectData", "manifest.dcf")))
  expect_identical(leftovers(pkg), character())
})

test_that("saving and reconciling through a linked package root is supported", {
  skip_if_no_dir_links()
  pkg <- new_pkg()
  linked <- file.path(withr::local_tempdir(), "linked_root")
  expect_true(local_dir_link(real_root(pkg), linked))
  save_quiet(df, "psms", package_dir = linked)
  save_quiet(df, "psms", package_dir = linked, overwrite = TRUE)
  unlink(file.path(pkg, "inst", "projectData"), recursive = TRUE)
  manifest_quiet(package_dir = linked)
  expect_true(file.exists(file.path(pkg, "inst", "projectData", "manifest.dcf")))
  expect_same_rows(open_saved(pkg, "psms"), df)
  expect_identical(leftovers(pkg), character())
})
