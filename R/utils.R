`%||%` <- function(x, y) if (is.null(x)) y else x

is_string <- function(x) is.character(x) && length(x) == 1L && !is.na(x) && nzchar(x)

is_flag <- function(x) is.logical(x) && length(x) == 1L && !is.na(x)

abort_pdarrow <- function(..., class = NULL, call = NULL) {
  stop(structure(
    class = c(class, "projectData.arrow_error", "error", "condition"),
    list(message = paste0(...), call = call)
  ))
}

is_symlink <- function(paths) {
  link <- Sys.readlink(paths)
  !is.na(link) & nzchar(link)
}

# TRUE for relative paths without drive letters, URI schemes, UNC or
# absolute prefixes, backslashes, control separators or traversal segments.
is_plain_relative <- function(paths) {
  paths[is.na(paths)] <- ""
  bad_form <- grepl("^(/|\\\\|~)|^[A-Za-z][A-Za-z0-9+.-]*:|[\\\\\t\n\r]", paths)
  bad_segment <- vapply(
    strsplit(paths, "/", fixed = TRUE),
    function(s) !length(s) || any(s %in% c("", ".", "..")),
    NA
  )
  nzchar(paths) & !bad_form & !bad_segment
}

# normalizePath() resolves links only for paths that exist (macOS /var is a link
# to /private/var), so a missing path is resolved through its nearest existing
# parent. Otherwise a missing file would look like it lies outside its own directory.
real_path <- function(paths) {
  one <- function(p) {
    if (is.na(p)) return(NA_character_)
    if (file.exists(p) || is_symlink(p)) return(normalizePath(p, winslash = "/", mustWork = FALSE))
    parent <- dirname(p)
    if (identical(parent, p) || identical(parent, ".")) return(normalizePath(p, winslash = "/", mustWork = FALSE))
    file.path(sub("/+$", "", one(parent)), basename(p))
  }
  vapply(paths, one, "", USE.NAMES = FALSE)
}

is_inside <- function(paths, dir, windows = .Platform$OS.type == "windows") {
  real_dir <- real_path(dir)
  real <- real_path(paths)
  prefix <- paste0(sub("/+$", "", real_dir), "/")
  if (windows) startsWith(tolower(real), tolower(prefix)) else startsWith(real, prefix)
}

# Every entry below `dir`, as paths relative to it, with a kind column.
list_tree <- function(dir) {
  rel <- list.files(dir, recursive = TRUE, all.files = TRUE, no.. = TRUE, include.dirs = TRUE)
  full <- file.path(dir, rel)
  kind <- ifelse(
    is_symlink(full) | is_redirected(full, rel, dir), "symlink",
    ifelse(dir.exists(full), "dir", ifelse(file.exists(full), "file", "other"))
  )
  data.frame(path = rel, kind = kind, stringsAsFactors = FALSE)
}

# TRUE where the real location of `dir`/`rel` is not where its name says. This is
# how Windows directory junctions are caught, since Sys.readlink() does not
# report them; on Unix it agrees with is_symlink().
is_redirected <- function(full, rel, dir, windows = .Platform$OS.type == "windows") {
  expected <- file.path(real_path(dir), rel)
  real <- real_path(full)
  differs <- if (windows) tolower(real) != tolower(expected) else real != expected
  file.exists(full) & differs
}

# A symbolic link or, on Windows, a junction, at `path` itself (ancestors may be links).
is_link <- function(paths) is_symlink(paths) | is_redirected(paths, basename(paths), dirname(paths))

remove_tree <- function(path) {
  if (is_symlink(path)) return(isTRUE(file.remove(path)))
  if (!file.exists(path)) return(TRUE)
  unlink(path, recursive = TRUE)
  !file.exists(path)
}

move_path <- function(from, to) {
  isTRUE(suppressWarnings(file.rename(from, to)))
}

process_alive <- function(pid) {
  if (is.na(pid)) return(FALSE)
  if (.Platform$OS.type == "windows") return(windows_process_alive(pid))
  isTRUE(tools::pskill(pid, 0L))
}

# tools::pskill() terminates on Windows, so ask tasklist instead. If it cannot
# be run, report the process as alive: a lock is then never broken wrongly.
windows_process_alive <- function(pid) {
  out <- tryCatch(
    suppressWarnings(system2("tasklist", c("/FI", shQuote(paste0("PID eq ", pid), type = "cmd"), "/NH", "/FO", "CSV"),
                             stdout = TRUE, stderr = FALSE)),
    error = function(e) NULL
  )
  if (is.null(out) || !is.null(attr(out, "status"))) return(TRUE)
  any(grepl(paste0('^"[^"]*","', pid, '",'), out))
}

check_package_source <- function(package_dir, call = NULL) {
  if (!is_string(package_dir)) {
    abort_pdarrow("`package_dir` must be a single path.", class = "projectData.arrow_package_dir_error", call = call)
  }
  if (!dir.exists(package_dir)) {
    abort_pdarrow("`package_dir` ('", package_dir, "') is not an existing directory.",
                  class = "projectData.arrow_package_dir_error", call = call)
  }
  root <- real_path(package_dir)
  if (file.exists(file.path(root, "Meta", "package.rds"))) {
    abort_pdarrow("'", root, "' is an installed package. Run this on the package source ",
                  "directory; installed packages are read-only.",
                  class = "projectData.arrow_package_dir_error", call = call)
  }
  desc <- file.path(root, "DESCRIPTION")
  pkg <- if (file.exists(desc)) {
    tryCatch(read.dcf(desc, fields = "Package")[1L, 1L], error = function(e) NA_character_)
  } else {
    NA_character_
  }
  if (is.na(pkg)) {
    abort_pdarrow("'", root, "' is not an R package source directory ",
                  "(no DESCRIPTION file with a Package field).",
                  class = "projectData.arrow_package_dir_error", call = call)
  }
  root
}

manifest_path <- function(root) file.path(root, "inst", "projectData", "manifest.dcf")
