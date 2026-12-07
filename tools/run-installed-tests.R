# Builds the source tarball, installs it into a throwaway library and runs the
# whole test suite against the installed package in this fresh Rscript process.
# The installed-package integration tests start further fresh R processes.
#
# Fails on any failure or error, and on any skip that is not in the allowlist
# below, so a capability that is missing on a runner cannot pass silently.
# Writes ci-logs/ (JUnit XML, skip report). Usage: Rscript tools/run-installed-tests.R
Sys.setenv(NOT_CRAN = "true")
dir.create("ci-logs", showWarnings = FALSE)
logs <- normalizePath("ci-logs", mustWork = TRUE)
work <- tempfile("pdarrow-ci-")
dir.create(work)
lib <- file.path(work, "library with spaces")
dir.create(lib)

r <- file.path(R.home("bin"), "R")
run <- function(...) {
  status <- system2(r, c(...))
  if (status != 0L) stop("command failed: R ", paste(c(...), collapse = " "), call. = FALSE)
}
# R CMD build writes the tarball to the working directory.
source_dir <- getwd()
setwd(work)
run("CMD", "build", "--no-manual", "--no-build-vignettes", shQuote(source_dir))
setwd(source_dir)
tarball <- list.files(work, pattern = "^projectData\\.arrow_.*\\.tar\\.gz$", full.names = TRUE)
stopifnot(length(tarball) == 1L)
run("CMD", "INSTALL", paste0("--library=", shQuote(lib)), shQuote(tarball))
.libPaths(c(lib, .libPaths()))
message("testing the installed package at ", find.package("projectData.arrow"))

# Skips that are expected on every runner, or that name a capability the runner
# genuinely lacks. Anything else is a failure. Matched against the skip message.
allowed_skips <- c(
  "set PROJECTDATA_ARROW_MASSIVEKB_TSV",
  "file symbolic links on Windows need Developer Mode",
  # Dangling links cannot be created portably on Windows (skip_on_os)
  "dangling links on a destination path are refused and named -- Reason: On Windows",
  # The real split-filesystem tests need an unprivileged mount namespace: Linux
  # with user namespaces enabled. macOS, Windows and hardened Linux runners lack it;
  # the fault-injected refusal and recovery tests cover them.
  "unprivileged mount namespaces are not available here"
)

res <- testthat::test_dir(
  "tests/testthat",
  package = "projectData.arrow", load_package = "installed",
  reporter = testthat::MultiReporter$new(list(
    testthat::CheckReporter$new(),
    testthat::JunitReporter$new(file = file.path(logs, "junit.xml"))
  )),
  stop_on_failure = FALSE, stop_on_warning = FALSE
)
df <- as.data.frame(res)

skips <- unlist(lapply(res, function(t) {
  vapply(Filter(function(x) inherits(x, "expectation_skip"), t$results),
         function(x) paste0(t$file, ": ", t$test, " -- ", conditionMessage(x)), "")
}), use.names = FALSE)
writeLines(c(paste("tests:", nrow(df), " expectations:", sum(df$nb), " failed:", sum(df$failed),
                   " errors:", sum(df$error), " skipped tests:", sum(df$skipped)), skips),
           file.path(logs, "skips.txt"))
message(paste(c("Skips:", if (length(skips)) skips else "none"), collapse = "\n  "))

unexpected <- skips[!vapply(skips, function(s) any(vapply(allowed_skips, grepl, NA, x = s, fixed = TRUE)), NA)]
summary_file <- Sys.getenv("GITHUB_STEP_SUMMARY")
if (nzchar(summary_file)) {
  cat("### Installed-package tests\n\n",
      sprintf("%d tests, %d expectations, %d failed, %d errors, %d skipped\n\n", nrow(df), sum(df$nb),
              sum(df$failed), sum(df$error), sum(df$skipped)),
      if (length(skips)) paste0("- ", skips, "\n"), file = summary_file, append = TRUE, sep = "")
}
if (any(df$failed > 0L) || any(df$error)) stop("test failures; see ci-logs/junit.xml", call. = FALSE)
if (length(unexpected)) stop("unexpected skips:\n", paste(unexpected, collapse = "\n"), call. = FALSE)
