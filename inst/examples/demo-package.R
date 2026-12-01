# Helpers that build and install a tiny data package, for the vignette, the
# examples and the installed-package tests. Not part of the package API.

demo_description <- function(name, suggests = "projectData.arrow") {
  c(
    paste0("Package: ", name), "Title: Demo Data", "Version: 0.0.1",
    "Description: Demo data for projectData.arrow.", "License: MIT + file LICENSE",
    "Authors@R: person('A', 'B', email = 'a@b.org', role = c('aut', 'cre'))",
    paste0("Suggests: ", suggests), "Encoding: UTF-8"
  )
}

# A package source tree with one ordinary dataset and no Arrow resources yet.
demo_source_package <- function(dir, name = "demoArrowData", suggests = "projectData.arrow") {
  src <- file.path(dir, name)
  dir.create(file.path(src, "data"), recursive = TRUE)
  dir.create(file.path(src, "R"))
  writeLines(demo_description(name, suggests), file.path(src, "DESCRIPTION"))
  writeLines(c("YEAR: 2026", "COPYRIGHT HOLDER: demo"), file.path(src, "LICENSE"))
  writeLines("", file.path(src, "NAMESPACE"))
  plain <- data.frame(id = 1:3, label = c("a", "b", "c"))
  save(plain, file = file.path(src, "data", "plain.rda"), version = 2)
  src
}

# Installs a package directory into `lib` without documentation.
demo_install <- function(path, lib) {
  dir.create(lib, showWarnings = FALSE, recursive = TRUE)
  out <- suppressWarnings(system2(
    file.path(R.home("bin"), "R"),
    c("CMD", "INSTALL", "--no-docs", "--no-test-load", paste0("--library=", shQuote(lib)), shQuote(path)),
    stdout = TRUE, stderr = TRUE
  ))
  status <- attr(out, "status")
  if (!is.null(status) && status != 0L) stop("install failed:\n", paste(out, collapse = "\n"), call. = FALSE)
  invisible(lib)
}

# A mixed data package: an ordinary dataset plus a partitioned Parquet Dataset
# (`psms`) and a small Table-only IPC stream (`events`), installed into `lib`.
demo_data_package <- function(work, lib, name = "demoArrowData") {
  src <- demo_source_package(work, name)
  psms <- data.frame(
    charge = c(2L, 2L, 3L, 3L, 4L),
    source_file = c("a.mzML", "a.mzML", "b.mzML", "c.mzML", "c.mzML"),
    peptide = c("AK", "BK", "CK", "DK", NA)
  )
  projectData.arrow::save_arrow_dataset(psms, "psms", package_dir = src, partitioning = "charge")
  stream <- file.path(work, "events.arrows")
  arrow::write_ipc_stream(data.frame(id = 1:4, kind = c("x", "y", "x", "z")), stream)
  projectData.arrow::save_arrow_dataset(stream, "events", package_dir = src, format = "ipc_stream")
  demo_install(src, lib)
  invisible(src)
}
