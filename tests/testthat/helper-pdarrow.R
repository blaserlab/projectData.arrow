demo <- new.env()
sys.source(system.file("examples", "demo-package.R", package = "projectData.arrow"), envir = demo)
state <- new.env()

# A fresh, empty package source tree with a DESCRIPTION.
new_pkg <- function(name = "tpkg", env = parent.frame()) {
  dir <- withr::local_tempdir(.local_envir = env)
  pkg <- file.path(dir, name)
  dir.create(file.path(pkg, "R"), recursive = TRUE)
  writeLines(demo$demo_description(name), file.path(pkg, "DESCRIPTION"))
  writeLines("", file.path(pkg, "NAMESPACE"))
  pkg
}

save_quiet <- function(...) suppressMessages(save_arrow_dataset(...))
manifest_quiet <- function(...) suppressMessages(write_arrow_manifest(...))

res_dir <- function(pkg, name) file.path(pkg, "inst", "extdata", paste0(name, ".pdarrow"))

# Opens a saved resource straight from the source tree, with its recorded mode.
open_saved <- function(pkg, name) {
  dir <- res_dir(pkg, name)
  mode <- projectData.arrow:::read_resource(dir)$meta$access
  projectData.arrow:::open_resource(dir, name, mode)
}

collect_any <- function(x) {
  if (inherits(x, "Table")) as.data.frame(x) else as.data.frame(dplyr::collect(x))
}

expect_same_rows <- function(got, expected, by = names(expected)[[1L]]) {
  got <- collect_any(got)
  expect_setequal(names(got), names(expected))
  got <- got[order(got[[by]]), names(expected), drop = FALSE]
  expected <- expected[order(expected[[by]]), , drop = FALSE]
  rownames(got) <- rownames(expected) <- NULL
  expect_equal(got, expected, ignore_attr = TRUE)
}

fixture_df <- function() {
  data.frame(
    id = 1:6,
    charge = c(2L, 2L, 3L, 3L, 4L, 2L),
    source_file = c("a", "a", "b", "c", "c", "b"),
    score = c(1.5, 2, NA, 4, 5.25, 6),
    peptide = c("AK", "BK", NA, "DK", "EK", "FK"),
    stringsAsFactors = FALSE
  )
}

# Files on disk, relative to `dir`, with sizes, as a state fingerprint.
fingerprint <- function(dir) {
  rel <- list.files(dir, recursive = TRUE, all.files = TRUE, include.dirs = TRUE, no.. = TRUE)
  full <- file.path(dir, rel)
  is_dir <- dir.exists(full)
  md5 <- rep(NA_character_, length(rel))
  md5[!is_dir] <- unname(tools::md5sum(full[!is_dir]))
  data.frame(path = rel, dir = is_dir, md5 = md5)
}

# Where the adapter can be found by fresh R sessions: its own installation under
# R CMD check, otherwise a temporary installation of the working tree.
adapter_lib <- function() {
  if (!is.null(state$adapter_lib)) return(state$adapter_lib)
  pkgdir <- find.package("projectData.arrow")
  state$adapter_lib <- if (file.exists(file.path(pkgdir, "Meta", "package.rds"))) {
    character()
  } else {
    lib <- tempfile("adapter-lib-")
    demo$demo_install(pkgdir, lib)
    lib
  }
  state$adapter_lib
}

install_into <- function(src, lib) demo$demo_install(src, lib)

fresh <- function(libs, fn, args = list()) {
  skip_if_not_installed("callr")
  callr::r(fn, args = args, libpath = c(libs, adapter_lib(), .libPaths()), show = FALSE)
}

skip_if_no_links <- function() {
  skip_on_os("windows")
  tmp <- tempfile()
  dir.create(tmp)
  withr::defer(unlink(tmp, recursive = TRUE))
  skip_if(!isTRUE(suppressWarnings(file.symlink(tmp, tempfile()))), "symbolic links unavailable")
}

# Child processes load the working tree under devtools::test() and the installed
# package under R CMD check.
child_env <- function() {
  pkgdir <- find.package("projectData.arrow")
  installed <- file.exists(file.path(pkgdir, "Meta", "package.rds"))
  c(callr::rcmd_safe_env(), PDARROW_SRC = if (installed) "" else pkgdir)
}
