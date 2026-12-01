df <- fixture_df()

# A saved, partitioned resource copied to a scratch location for tampering.
tamperable <- function(env = parent.frame()) {
  pkg <- new_pkg(env = env)
  save_quiet(df, "psms", package_dir = pkg, partitioning = "charge")
  copy <- withr::local_tempdir(.local_envir = env)
  file.copy(res_dir(pkg, "psms"), copy, recursive = TRUE)
  file.path(copy, "psms.pdarrow")
}

check <- function(dir) projectData.arrow:::check_resource(dir, "psms")

rewrite_inventory <- function(dir, fn) {
  f <- file.path(dir, "inventory.tsv")
  inv <- utils::read.delim(f, quote = "", stringsAsFactors = FALSE)
  utils::write.table(fn(inv), f, sep = "\t", quote = FALSE, row.names = FALSE)
}

test_that("an intact resource validates without opening a reader", {
  dir <- tamperable()
  testthat::local_mocked_bindings(
    open_dataset = function(...) stop("reader opened"), read_parquet = function(...) stop("reader opened"),
    as_arrow_table = function(...) stop("reader opened"), .package = "arrow"
  )
  expect_true(check(dir))
})

test_that("malformed or unsupported metadata is diagnosed, not trusted", {
  dir <- tamperable()
  meta <- file.path(dir, "pdarrow.dcf")
  good <- readLines(meta)
  for (bad in list(
    sub("MarkerVersion: 1", "MarkerVersion: 2", good),
    sub("Marker: projectData.arrow", "Marker: other", good),
    sub("Name: psms", "Name: nope", good),
    sub("Format: parquet", "Format: orc", good),
    sub("Access: dataset", "Access: lazy", good),
    sub("Partitioning: hive", "Partitioning: none", good),
    good[!grepl("^Format", good)],
    "not dcf ::: at all"
  )) {
    writeLines(bad, meta)
    expect_type(check(dir), "character")
  }
  writeLines(good, meta)
  expect_true(check(dir))
  file.remove(meta)
  expect_match(check(dir), "marker")
  writeLines(good, meta)
  writeBin(raw(), file.path(dir, "inventory.tsv"))
  expect_match(check(dir), "inventory")
})

test_that("a Dataset resource cannot be served by the Table loader or the reverse", {
  dir <- tamperable()
  expect_match(projectData.arrow:::check_resource(dir, "psms", "table"), "authored with access = 'dataset'")
  expect_true(projectData.arrow:::check_resource(dir, "psms", "dataset"))
  d <- projectData.arrow:::validate_descriptor(
    list(resource = "psms", source = "extdata/psms.pdarrow", objects = "psms"), dirname(dirname(dir)) |> (\(r) {
      # Present the copy under an installed-style root.
      root <- withr::local_tempdir(.local_envir = parent.frame(3))
      dir.create(file.path(root, "extdata"))
      file.copy(dir, file.path(root, "extdata"), recursive = TRUE)
      root
    })(), "table"
  )
  expect_match(d, "retrieved through the projectData.arrow::dataset loader")
})

test_that("missing, extra and resized fragments are caught from the inventory alone", {
  dir <- tamperable()
  frags <- list.files(file.path(dir, "payload"), recursive = TRUE, full.names = TRUE)
  keep <- readBin(frags[[1L]], "raw", file.size(frags[[1L]]))
  file.remove(frags[[1L]])
  expect_match(check(dir), "missing payload")
  writeBin(keep, frags[[1L]])
  expect_true(check(dir))
  writeBin(c(keep, as.raw(1L)), frags[[1L]])
  expect_match(check(dir), "differ in size")
  writeBin(keep, frags[[1L]])
  writeLines("x", file.path(dir, "payload", "extra.parquet"))
  expect_match(check(dir), "unexpected payload")
  file.remove(file.path(dir, "payload", "extra.parquet"))
  writeLines("x", file.path(dir, "stray.txt"))
  expect_match(check(dir), "unexpected entries")
  file.remove(file.path(dir, "stray.txt"))
  expect_true(check(dir))
})

test_that("a missing fragment is reported as missing when the resource sits behind a linked ancestor", {
  skip_if_no_dir_links()
  dir <- tamperable()
  base <- withr::local_tempdir()
  link <- file.path(base, "alias")
  expect_true(local_dir_link(dirname(dir), link))
  via <- file.path(link, basename(dir))
  frag <- list.files(file.path(via, "payload"), recursive = TRUE, full.names = TRUE)[[1L]]
  file.remove(frag)
  expect_match(check(via), "missing payload")
})

test_that("stored paths that are not plain relative paths under payload/ are refused", {
  dir <- tamperable()
  for (evil in c("../psms.pdarrow/pdarrow.dcf", "/etc/passwd", "C:/Windows/win.ini", "\\\\server\\share\\x",
                 "file:///etc/passwd", "payload/../../x", "payload//x", "~/x", "outside/x.parquet")) {
    dir2 <- tamperable()
    rewrite_inventory(dir2, function(inv) {
      inv$path[[1L]] <- evil
      inv
    })
    expect_match(check(dir2), "plain relative path|resolves outside|missing", info = evil)
  }
  expect_true(check(dir))
})

test_that("a file link that escapes the resource is refused", {
  skip_if_no_file_links()
  dir <- tamperable()
  outside <- withr::local_tempdir()
  writeLines("secret", file.path(outside, "secret.parquet"))
  frags <- list.files(file.path(dir, "payload"), recursive = TRUE, full.names = TRUE)
  file.remove(frags[[1L]])
  file.symlink(file.path(outside, "secret.parquet"), frags[[1L]])
  expect_match(check(dir), "symbolic links")
})

test_that("directory links that escape the resource are refused, nested or at the resource itself", {
  skip_if_no_dir_links()
  outside <- withr::local_tempdir()

  dir <- tamperable()
  part <- list.files(file.path(dir, "payload"), full.names = TRUE)[[1L]]
  moved <- file.path(outside, "moved")
  file.rename(part, moved)
  expect_true(local_dir_link(moved, part))
  expect_match(check(dir), "symbolic links")

  dir <- tamperable()
  link <- file.path(withr::local_tempdir(), "link.pdarrow")
  expect_true(local_dir_link(dir, link))
  expect_match(projectData.arrow:::check_resource(link, "psms"), "symbolic link")
})

test_that("the resource opens from a path with spaces and from behind a linked ancestor", {
  skip_if_no_dir_links()
  dir <- tamperable()
  base <- withr::local_tempdir()
  spaced <- file.path(base, "a b", "c d")
  dir.create(spaced, recursive = TRUE)
  file.copy(dir, spaced, recursive = TRUE)
  target <- file.path(spaced, "psms.pdarrow")
  ds <- projectData.arrow:::open_resource(target, "psms", "dataset")
  expect_equal(nrow(collect_any(ds)), nrow(df))
  link <- file.path(base, "alias")
  expect_true(local_dir_link(file.path(base, "a b"), link))
  expect_true(projectData.arrow:::check_resource(file.path(link, "c d", "psms.pdarrow"), "psms"))
  ds2 <- projectData.arrow:::open_resource(file.path(link, "c d", "psms.pdarrow"), "psms", "dataset")
  expect_equal(sort(collect_any(dplyr::filter(ds2, charge == 3L))$id), c(3L, 4L))
})

test_that("an install path that looks like a partition key does not leak into partition values", {
  dir <- tamperable()
  base <- withr::local_tempdir()
  weird <- file.path(base, "charge=99", "x=1")
  dir.create(weird, recursive = TRUE)
  file.copy(dir, weird, recursive = TRUE)
  ds <- projectData.arrow:::open_resource(file.path(weird, "psms.pdarrow"), "psms", "dataset")
  expect_equal(sort(unique(collect_any(ds)$charge)), c(2L, 3L, 4L))
})

test_that("recorded hashes are verified only on an explicit audit", {
  dir <- tamperable()
  expect_equal(projectData.arrow:::audit_resource(dir), character())
  f <- list.files(file.path(dir, "payload"), recursive = TRUE, full.names = TRUE)[[1L]]
  size <- file.size(f)
  writeBin(as.raw(rep(7L, size)), f)
  expect_true(check(dir))
  expect_equal(length(projectData.arrow:::audit_resource(dir)), 1L)
})

test_that("authoring refuses hidden, empty and mixed-format inputs", {
  src <- withr::local_tempdir()
  arrow::write_parquet(df, file.path(src, "a.parquet"))
  pkg <- new_pkg()
  hidden <- withr::local_tempdir()
  arrow::write_parquet(df, file.path(hidden, "_part.parquet"))
  expect_error(save_quiet(hidden, "x", package_dir = pkg), "must not start with")
  empty <- withr::local_tempdir()
  expect_error(save_quiet(empty, "x", package_dir = pkg), "no files")
  mixed <- withr::local_tempdir()
  arrow::write_parquet(df, file.path(mixed, "a.parquet"))
  arrow::write_ipc_file(df, file.path(mixed, "b.arrow"))
  expect_error(save_quiet(mixed, "x", package_dir = pkg), "mixes formats")
})

test_that("authoring refuses linked inputs and copies a linked single file as a regular file", {
  skip_if_no_file_links()
  src <- withr::local_tempdir()
  arrow::write_parquet(df, file.path(src, "a.parquet"))
  file.symlink(file.path(src, "a.parquet"), file.path(src, "b.parquet"))
  pkg <- new_pkg()
  expect_error(save_quiet(src, "x", package_dir = pkg), "symbolic links")
  single <- file.path(withr::local_tempdir(), "link.parquet")
  file.symlink(file.path(src, "a.parquet"), single)
  expect_no_error(save_quiet(single, "viaLink", package_dir = pkg))
  expect_false(any(nzchar(Sys.readlink(list.files(res_dir(pkg, "viaLink"), recursive = TRUE, full.names = TRUE)))))
})

test_that("authoring refuses a directory link inside an input directory", {
  skip_if_no_dir_links()
  src <- withr::local_tempdir()
  arrow::write_parquet(df, file.path(src, "a.parquet"))
  other <- withr::local_tempdir()
  arrow::write_parquet(df, file.path(other, "c.parquet"))
  expect_true(local_dir_link(other, file.path(src, "sub")))
  expect_error(save_quiet(src, "x", package_dir = new_pkg()), "symbolic links")
})
