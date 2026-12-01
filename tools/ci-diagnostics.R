# Logs what a CI job actually ran on, and optionally fails if Arrow is not the
# version the job claims to test. Usage:
#   Rscript tools/ci-diagnostics.R [--expect-arrow=14.0.0.2]
args <- commandArgs(trailingOnly = TRUE)
expect <- sub("^--expect-arrow=", "", grep("^--expect-arrow=", args, value = TRUE))

version_of <- function(pkg) {
  if (requireNamespace(pkg, quietly = TRUE)) as.character(utils::packageVersion(pkg)) else "not installed"
}
info <- Sys.info()
arrow_version <- version_of("arrow")

lines <- c(
  paste("runner OS:", info[["sysname"]], info[["release"]]),
  paste("runner architecture:", R.version$arch, "/", info[["machine"]]),
  paste("R:", R.version.string),
  paste("platform:", R.version$platform),
  paste("projectData:", version_of("projectData")),
  paste("arrow:", arrow_version),
  paste("projectData.arrow:", version_of("projectData.arrow")),
  paste("testthat:", version_of("testthat")),
  paste("callr:", version_of("callr")),
  paste("user:", Sys.info()[["user"]], if (.Platform$OS.type == "unix") paste0("(uid ", system2("id", "-u", stdout = TRUE), ")"))
)
if (arrow_version != "not installed") {
  caps <- arrow::arrow_info()$capabilities
  codecs <- vapply(c("gzip", "snappy", "zstd", "lz4", "brotli", "bz2"), arrow::codec_is_available, NA)
  lines <- c(
    lines,
    paste("arrow capabilities:", paste0(names(caps), "=", unlist(caps), collapse = ", ")),
    paste("arrow codecs:", paste0(names(codecs), "=", codecs, collapse = ", ")),
    paste("arrow library:", find.package("arrow"))
  )
}
writeLines(lines)

summary_file <- Sys.getenv("GITHUB_STEP_SUMMARY")
if (nzchar(summary_file)) {
  cat("### Environment\n\n```\n", paste(lines, collapse = "\n"), "\n```\n", file = summary_file, append = TRUE, sep = "")
}

if (length(expect)) {
  if (!identical(arrow_version, expect)) {
    stop("expected arrow ", expect, " but found ", arrow_version, call. = FALSE)
  }
  message("verified: arrow ", arrow_version)
}
