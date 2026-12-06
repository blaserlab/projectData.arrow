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

manifest_text <- function(pkg) readLines(file.path(pkg, "inst", "projectData", "manifest.dcf"))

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

# Files on disk, relative to `dir`, with checksums, as a state fingerprint. The
# persistent lock file is not package state: it exists once any writer has run.
fingerprint <- function(dir) {
  rel <- list.files(dir, recursive = TRUE, all.files = TRUE, include.dirs = TRUE, no.. = TRUE)
  rel <- setdiff(rel, ".projectData.arrow-lock")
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

# Where the adapter is installed for children that find it through a library
# path: its own installation under R CMD check, otherwise the temporary
# installation of the working tree.
expected_installed_path <- function() {
  lib <- adapter_lib()
  path <- if (length(lib)) file.path(lib, "projectData.arrow") else find.package("projectData.arrow")
  normalizePath(path, winslash = "/", mustWork = TRUE)
}

# Runs in a child, which must load the adapter from `expected` and nowhere else.
# Two installations can report the same version, so the path is what is compared.
# Self-contained (base R only), so it carries no reference to a test environment.
check_child_adapter <- function(expected, require_loaded = TRUE) {
  if (!"projectData.arrow" %in% loadedNamespaces()) {
    if (require_loaded) stop("the child did not load projectData.arrow; expected it from '", expected, "'", call. = FALSE)
    return(invisible(NULL))
  }
  got <- normalizePath(getNamespaceInfo(asNamespace("projectData.arrow"), "path"), winslash = "/", mustWork = FALSE)
  want <- normalizePath(expected, winslash = "/", mustWork = FALSE)
  if (!identical(got, want)) {
    stop("the child loaded projectData.arrow from '", got, "' but '", want, "' was expected", call. = FALSE)
  }
  invisible(got)
}
environment(check_child_adapter) <- globalenv()

# Runs `fn(...)` in a fresh R session whose library path starts with `libs`, then
# fails unless the adapter it loaded came from `expected`. `adapter = FALSE` is for
# children that may legitimately never load it.
fresh <- function(libs, fn, args = list(), adapter = TRUE, expected = expected_installed_path()) {
  skip_if_not_installed("callr")
  runner <- function(fn, args, expected, adapter, check) {
    result <- do.call(fn, args)
    check(expected, require_loaded = adapter)
    result
  }
  environment(runner) <- globalenv()
  # What callr::r() does to its own function: a closure that kept its test
  # environment would make the child load the adapter just to deserialize it.
  environment(fn) <- globalenv()
  callr::r(runner, args = list(fn, args, expected, adapter, check_child_adapter),
           libpath = c(libs, adapter_lib(), .libPaths()), show = FALSE)
}

is_windows <- function() .Platform$OS.type == "windows"

# A directory link: a symbolic link on Unix, a junction on Windows (no privilege needed).
make_dir_link <- function(target, link) {
  if (is_windows()) {
    win <- function(p) normalizePath(p, winslash = "\\", mustWork = FALSE)
    out <- suppressWarnings(system2("cmd", c("/c", "mklink", "/J", shQuote(win(link), "cmd"), shQuote(win(target), "cmd")),
                                    stdout = TRUE, stderr = TRUE))
    is.null(attr(out, "status")) && dir.exists(link)
  } else {
    isTRUE(suppressWarnings(file.symlink(target, link)))
  }
}

# Removes a Windows junction without touching its target, which unlink(recursive = TRUE) may not guarantee.
remove_dir_link <- function(link) {
  if (is_windows()) {
    suppressWarnings(system2("cmd", c("/c", "rmdir", shQuote(normalizePath(link, winslash = "\\"), "cmd")),
                             stdout = TRUE, stderr = TRUE))
  }
  # On Unix unlink() removes a link without following it, so nothing is needed.
  invisible()
}

# Creates a directory link scheduled for removal before its tempdir is cleaned up.
local_dir_link <- function(target, link, env = parent.frame()) {
  ok <- make_dir_link(target, link)
  if (ok) withr::defer(remove_dir_link(link), envir = env)
  ok
}

skip_if_no_dir_links <- function() {
  base <- withr::local_tempdir()
  target <- file.path(base, "t")
  dir.create(target)
  link <- file.path(base, "l")
  ok <- make_dir_link(target, link)
  if (ok) remove_dir_link(link)
  skip_if_not(ok, paste0("cannot create a ", if (is_windows()) "directory junction (mklink /J)" else "symbolic link",
                         " on this runner"))
}

skip_if_no_file_links <- function() {
  skip_if(is_windows() && !isTRUE(suppressWarnings(file.symlink(tempfile(), tempfile()))),
          "file symbolic links on Windows need Developer Mode or elevation, unavailable on this runner")
  base <- withr::local_tempdir()
  writeLines("x", file.path(base, "f"))
  skip_if_not(isTRUE(suppressWarnings(file.symlink(file.path(base, "f"), file.path(base, "l")))),
              "cannot create a file symbolic link on this runner")
}

# Makes `dir` unwritable and checks that this runner really cannot write to it
# (root, or a Windows ACL that is not enforced, would invalidate a read-only test).
# Restores permissions at the end of the calling test. Skips with the reason otherwise.
local_readonly_tree <- function(dir, env = parent.frame()) {
  all_paths <- function() c(dir, list.files(dir, recursive = TRUE, all.files = TRUE, include.dirs = TRUE,
                                            full.names = TRUE, no.. = TRUE))
  if (is_windows()) {
    icacls <- function(...) suppressWarnings(system2("icacls", c(...), stdout = TRUE, stderr = TRUE))
    win <- shQuote(normalizePath(dir, winslash = "\\"), "cmd")
    # Specific rights: the generic W also denies SYNCHRONIZE, which blocks reading.
    icacls(win, "/deny", "*S-1-1-0:(OI)(CI)(WD,AD,WEA,WA,DC)", "/T", "/C")
    withr::defer(icacls(win, "/remove:d", "*S-1-1-0", "/T", "/C"), envir = env)
  } else {
    Sys.chmod(all_paths(), "555")
    withr::defer(Sys.chmod(all_paths(), "755"), envir = env)
  }
  probe <- file.path(dir, ".write-probe")
  wrote <- suppressWarnings(tryCatch(file.create(probe), error = function(e) FALSE))
  if (isTRUE(wrote)) {
    file.remove(probe)
    skip(paste0("the install is still writable under this runner identity (",
                if (is_windows()) Sys.getenv("USERNAME") else paste0("uid ", system2("id", "-u", stdout = TRUE)),
                "); read-only behaviour cannot be tested here"))
  }
  invisible(dir)
}

# Child processes load the working tree under devtools::test() and the installed
# package under R CMD check.
child_env <- function() {
  pkgdir <- find.package("projectData.arrow")
  installed <- file.exists(file.path(pkgdir, "Meta", "package.rds"))
  c(callr::rcmd_safe_env(), PDARROW_SRC = if (installed) "" else pkgdir)
}

# A state fingerprint of selected paths below the package.
fingerprint_of <- function(pkg, rel) {
  full <- file.path(pkg, rel)
  if (dir.exists(full)) fingerprint(full) else unname(tools::md5sum(full))
}

# Staging directories and other leftovers; the persistent lock file is expected.
leftovers <- function(pkg) {
  setdiff(list.files(pkg, all.files = TRUE, no.. = TRUE, pattern = "^\\.projectData\\.arrow-"),
          ".projectData.arrow-lock")
}

# Starts an independent R process running `body(pkg, ...)` against the same
# package source as the test, loading the working tree or the installed adapter.
#
# `body` must be self-contained: its environment is replaced by the global
# environment, because a closure that kept its test environment would carry a
# reference to whichever copy of the adapter the child deserialized first (an
# older installed one), not the copy the child then loads for this run.
start_writer <- function(pkg, body, args = list(), libs = character(), expected = expected_writer_path()) {
  environment(body) <- globalenv()
  callr::r_bg(function(pkg, body, args, expected, check) {
    src <- Sys.getenv("PDARROW_SRC")
    if (nzchar(src)) pkgload::load_all(src, quiet = TRUE) else library(projectData.arrow)
    check(expected)
    do.call(body, c(list(pkg), args))
  }, list(pkg, body, args, expected, check_child_adapter), libpath = c(libs, .libPaths()), env = child_env())
}

# What a writer child loads: the working tree under devtools::test(), the
# installation under test under R CMD check.
expected_writer_path <- function() normalizePath(find.package("projectData.arrow"), winslash = "/", mustWork = TRUE)

# Runs a writer in the foreground, with the same adapter check as start_writer().
run_writer <- function(pkg, body, args = list()) {
  environment(body) <- globalenv()
  callr::r(function(pkg, body, args, expected, check) {
    src <- Sys.getenv("PDARROW_SRC")
    if (nzchar(src)) pkgload::load_all(src, quiet = TRUE) else library(projectData.arrow)
    check(expected)
    do.call(body, c(list(pkg), args))
  }, list(pkg, body, args, expected_writer_path(), check_child_adapter),
  libpath = .libPaths(), env = child_env(), show = FALSE)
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

# Runs `body(pkg, ...)` in a fresh process that hangs at a fault point, waits for it
# to get there, kills it and returns once it is dead.
kill_at <- function(pkg, fault, body, args = list()) {
  signal <- tempfile("signal-")
  fault$signal <- signal
  fault$mode <- "hang"
  environment(body) <- globalenv()
  p <- start_writer(pkg, function(pkg, fault, body, args) {
    options(projectData.arrow.fault = fault)
    do.call(body, c(list(pkg), args))
  }, list(fault, body, args))
  reached <- wait_for(signal, list(p))
  if (!reached) {
    diagnostics <- if (p$is_alive()) p$read_error() else tryCatch(p$read_all_error(), error = function(e) "")
    p$kill()
    fail(paste0("the process never reached '", fault$at, "': ", paste(utils::tail(diagnostics, 5L), collapse = " ")))
  }
  p$kill()
  p$wait(30000)
  expect_false(p$is_alive())
  invisible(p)
}
