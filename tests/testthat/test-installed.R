# Installed-package integration: every assertion about the consumer side runs in a
# fresh R session against a package installed into a throwaway library.

mixed_install <- function() {
  if (is.null(state$mixed)) {
    work <- tempfile("mixed-work-")
    dir.create(work)
    lib <- file.path(tempfile("mixed-lib-"), "lib with spaces")
    suppressMessages(demo$demo_data_package(work, lib))
    state$mixed <- list(work = work, lib = lib)
  }
  state$mixed
}

test_that("inventory and attachment open no reader; both lookups return the contracted classes", {
  skip_if_not_installed("callr")
  m <- mixed_install()
  out <- fresh(m$lib, function() {
    projectData::data_config(messages = FALSE)
    out <- list()
    projectData::data_attach("demoArrowData")
    out$arrow_after_attach <- isNamespaceLoaded("arrow")
    cat0 <- projectData::data_catalog()
    out$catalog <- cat0[order(cat0$exposed_name), c("exposed_name", "loader", "storage", "state")]
    out$arrow_after_catalog <- isNamespaceLoaded("arrow")
    deferred_psms <- psms
    explicit_events <- projectData::data_get("events", collection = "demoArrowData")
    out$classes <- list(psms = class(deferred_psms)[[1L]], events = class(explicit_events)[[1L]],
                        plain = class(plain)[[1L]])
    out$after <- projectData::data_catalog()[, c("exposed_name", "loader", "storage", "state")]
    out$psms_rows <- nrow(dplyr::collect(deferred_psms))
    out$charge2 <- sort(dplyr::collect(dplyr::filter(deferred_psms, charge == 2L))$source_file)
    out$events <- as.data.frame(explicit_events)
    out
  })
  expect_false(out$arrow_after_attach)
  expect_false(out$arrow_after_catalog)
  expect_equal(out$catalog$state, rep("unopened", 3))
  expect_equal(out$catalog$loader[out$catalog$exposed_name == "psms"], "projectData.arrow::dataset")
  expect_equal(out$catalog$loader[out$catalog$exposed_name == "events"], "projectData.arrow::table")
  # The loader is resolved from the manifest at first access, which is when its storage is known.
  expect_equal(out$after$storage[out$after$exposed_name == "psms"], "disk-backed")
  expect_equal(out$after$storage[out$after$exposed_name == "events"], "memory")
  expect_equal(out$classes, list(psms = "FileSystemDataset", events = "Table", plain = "data.frame"))
  expect_true(all(out$after$state == "ready"))
  expect_equal(out$psms_rows, 5L)
  expect_equal(out$charge2, c("a.mzML", "a.mzML"))
  expect_equal(out$events$kind, c("x", "y", "x", "z"))
})

test_that("a registered adapter declares storage in the catalog before anything is opened", {
  skip_if_not_installed("callr")
  m <- mixed_install()
  out <- fresh(m$lib, function() {
    projectData::data_config(messages = FALSE)
    projectData::data_loader_adapter("projectData.arrow")
    projectData::data_attach("demoArrowData")
    cat0 <- projectData::data_catalog()
    cat0[order(cat0$exposed_name), c("exposed_name", "loader", "storage", "state")]
  })
  expect_equal(out$storage, c("memory", "memory", "disk-backed")[match(out$exposed_name, c("events", "plain", "psms"))])
  expect_equal(out$state, rep("unopened", 3))
})

test_that("suffix aliases and collection-qualified lookup share one opening", {
  skip_if_not_installed("callr")
  m <- mixed_install()
  out <- fresh(m$lib, function() {
    projectData::data_config(messages = FALSE)
    projectData::data_attach("demoArrowData", suffix = ".arr")
    list(
      alias = identical(psms, psms.arr),
      qualified = identical(psms, projectData::data_get("psms", collection = "demoArrowData")),
      table_alias = identical(events, events.arr),
      rows = projectData::data_catalog()[, c("exposed_name", "resource")]
    )
  })
  expect_true(out$alias)
  expect_true(out$qualified)
  expect_true(out$table_alias)
  expect_equal(length(unique(out$rows$resource)), 3L)
})

test_that("the base data() placeholder prints retrieval instructions with neither dependency attached", {
  skip_if_not_installed("callr")
  m <- mixed_install()
  out <- fresh(m$lib, function() {
    e <- new.env()
    utils::data("psms", package = "demoArrowData", envir = e)
    before <- c(projectData = isNamespaceLoaded("projectData"), arrow = isNamespaceLoaded("arrow"),
                adapter = isNamespaceLoaded("projectData.arrow"))
    printed <- capture.output(print(e$psms))
    # A workspace placeholder masks the binding; explicit lookup still reaches the data.
    assign("psms", e$psms, envir = globalenv())
    projectData::data_config(messages = FALSE)
    projectData::data_attach("demoArrowData")
    list(before = before, printed = printed, class = class(projectData::data_get("psms", collection = "demoArrowData"))[[1L]],
         entries = sum(projectData::data_catalog()$exposed_name == "psms"))
  })
  expect_false(any(out$before))
  expect_match(paste(out$printed, collapse = "\n"), "projectData::data_attach(", fixed = TRUE)
  expect_match(paste(out$printed, collapse = "\n"), "rm(psms)", fixed = TRUE)
  expect_match(paste(out$printed, collapse = "\n"), "data_get(", fixed = TRUE)
  expect_equal(out$class, "FileSystemDataset")
  expect_equal(out$entries, 1L)
})

test_that("a session without the adapter still resolves ordinary datasets", {
  skip_if_not_installed("callr")
  skip_if_no_dir_links()
  m <- mixed_install()
  # A library holding projectData and its dependencies but not this adapter or arrow.
  db <- utils::installed.packages(lib.loc = .libPaths())
  deps <- tools::package_dependencies("projectData", db = db, recursive = TRUE, which = c("Depends", "Imports"))[[1L]]
  mini <- tempfile("mini-lib-")
  dir.create(mini)
  for (p in setdiff(c("projectData", deps), rownames(utils::installed.packages(priority = "base")))) {
    expect_true(local_dir_link(find.package(p), file.path(mini, p)))
  }
  out <- callr::r(function() {
    projectData::data_config(messages = FALSE)
    projectData::data_attach("demoArrowData")
    list(
      adapter_installed = requireNamespace("projectData.arrow", quietly = TRUE),
      plain = projectData::data_get("plain"),
      catalog = projectData::data_catalog()[, c("exposed_name", "state")],
      error = tryCatch({ projectData::data_get("psms"); "no error" }, error = function(e) conditionMessage(e))
    )
  }, libpath = c(m$lib, mini), show = FALSE)
  expect_false(out$adapter_installed)
  expect_equal(out$plain$label, c("a", "b", "c"))
  expect_equal(out$catalog$state[out$catalog$exposed_name == "plain"], "ready")
  expect_equal(out$catalog$state[out$catalog$exposed_name == "psms"], "unavailable-loader")
  expect_match(out$error, "projectData.arrow")
})

test_that("the installed package relocates, reads from a read-only linked library with the source gone", {
  skip_if_not_installed("callr")
  skip_if_no_dir_links()
  base <- withr::local_tempdir()
  work <- file.path(base, "authoring work")
  dir.create(work)
  lib_a <- file.path(base, "lib a")
  suppressMessages(demo$demo_data_package(work, lib_a))
  lib_b <- file.path(base, "relocated lib")
  dir.create(lib_b)
  file.copy(file.path(lib_a, "demoArrowData"), lib_b, recursive = TRUE)
  unlink(c(work, lib_a), recursive = TRUE)
  expect_false(dir.exists(work))
  link <- file.path(base, "linked lib")
  expect_true(local_dir_link(lib_b, link))
  everything <- function() list.files(lib_b, recursive = TRUE, all.files = TRUE, include.dirs = TRUE, full.names = TRUE)
  before <- fingerprint(lib_b)
  mtimes <- file.mtime(everything())
  local_readonly_tree(lib_b)
  elsewhere <- withr::local_tempdir()
  out <- fresh(link, function(wd) {
    setwd(wd)
    projectData::data_config(messages = FALSE)
    projectData::data_attach("demoArrowData")
    res <- dplyr::collect(dplyr::count(dplyr::filter(psms, charge == 3L), source_file))
    list(wd = identical(normalizePath(getwd()), normalizePath(wd)), res = res[order(res$source_file), ],
         events = nrow(as.data.frame(events)))
  }, list(elsewhere))
  expect_true(out$wd)
  expect_equal(out$res$source_file, c("b.mzML", "c.mzML"))
  expect_equal(out$events, 4L)
  expect_equal(fingerprint(lib_b), before)
  expect_equal(file.mtime(everything()), mtimes)
})

test_that("a relocated installation without any link or read-only mode works from another directory", {
  skip_if_not_installed("callr")
  base <- withr::local_tempdir()
  work <- file.path(base, "authoring work")
  dir.create(work)
  lib_a <- file.path(base, "lib a")
  suppressMessages(demo$demo_data_package(work, lib_a))
  lib_b <- file.path(base, "relocated lib")
  dir.create(lib_b)
  file.copy(file.path(lib_a, "demoArrowData"), lib_b, recursive = TRUE)
  unlink(c(work, lib_a), recursive = TRUE)
  out <- fresh(lib_b, function(wd) {
    setwd(wd)
    projectData::data_config(messages = FALSE)
    projectData::data_attach("demoArrowData")
    list(n = nrow(dplyr::collect(psms)), events = nrow(as.data.frame(events)))
  }, list(withr::local_tempdir()))
  expect_equal(out, list(n = 5L, events = 4L))
})

test_that("Dataset resources do their I/O at scan time, Table resources at first access", {
  df <- fixture_df()
  pkg <- new_pkg()
  save_quiet(df, "ds", package_dir = pkg, partitioning = "charge")
  save_quiet(df, "tb", package_dir = pkg, access = "table")

  calls <- new.env()
  calls$n <- 0L
  tick <- function(...) {
    calls$n <- calls$n + 1L
    stop("eager reader called")
  }
  testthat::local_mocked_bindings(
    as_arrow_table = tick, read_parquet = tick, read_csv_arrow = tick, read_delim_arrow = tick,
    read_ipc_file = tick, read_ipc_stream = tick, read_feather = tick, read_json_arrow = tick,
    .package = "arrow"
  )
  ds <- open_saved(pkg, "ds")
  expect_s3_class(ds, "Dataset")
  expect_equal(calls$n, 0L)
  expect_error(open_saved(pkg, "tb"), "could not be read into an Arrow Table")
  expect_gt(calls$n, 0L)
})

test_that("corrupt payload bytes surface at scan time for a Dataset and at first access for a Table", {
  df <- fixture_df()
  pkg <- new_pkg()
  save_quiet(df, "ds", package_dir = pkg)
  save_quiet(df, "tb", package_dir = pkg, access = "table")
  for (nm in c("ds", "tb")) {
    f <- list.files(file.path(res_dir(pkg, nm), "payload"), full.names = TRUE)
    size <- file.size(f)
    writeBin(as.raw(sample.int(255L, size, replace = TRUE)), f)
  }
  ds <- open_saved(pkg, "ds")
  expect_s3_class(ds, "Dataset")
  expect_error(collect_any(ds))
  expect_error(open_saved(pkg, "tb"), class = "projectData.arrow_read_error")
})

# ---- which adapter a child session actually loads -----------------------------------

expect_error_text <- function(object) {
  err <- expect_error(object)
  paste(c(conditionMessage(err), conditionMessage(err$parent)), collapse = "\n")
}

test_that("children are checked against the expected adapter installation, even when versions are equal", {
  skip_if_not_installed("callr")
  installed <- expected_installed_path()
  libs <- file.path(tempfile("copies-"), c("lib_a", "lib_b"))
  for (lib in libs) {
    dir.create(lib, recursive = TRUE)
    expect_true(all(file.copy(installed, lib, recursive = TRUE)))
  }
  copies <- file.path(libs, "projectData.arrow")
  version <- function(path) as.character(read.dcf(file.path(path, "DESCRIPTION"), fields = "Version")[1L, 1L])
  expect_equal(version(copies[[1L]]), version(copies[[2L]]))
  load_adapter <- function() loadNamespace("projectData.arrow")$.packageName

  # The first library on the path wins: lib_b is loaded, whichever copy the parent expects.
  expect_equal(fresh(libs[[2L]], load_adapter, expected = copies[[2L]]), "projectData.arrow")
  msg <- expect_error_text(fresh(libs[[2L]], load_adapter, expected = copies[[1L]]))
  expect_match(msg, normalizePath(copies[[2L]], winslash = "/"), fixed = TRUE)
  expect_match(msg, normalizePath(copies[[1L]], winslash = "/"), fixed = TRUE)
  expect_match(msg, "was expected", fixed = TRUE)

  # The check also runs when the child is expected to load the adapter and does not.
  expect_match(expect_error_text(fresh(libs[[1L]], function() 1L, expected = copies[[1L]])),
               "did not load projectData.arrow")
  expect_equal(fresh(libs[[1L]], function() 1L, adapter = FALSE, expected = copies[[1L]]), 1L)
})

test_that("a writer child fails when it loads an adapter from somewhere other than the expected path", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  wrong <- file.path(tempfile("elsewhere-"), "projectData.arrow")
  dir.create(wrong, recursive = TRUE)
  p <- start_writer(pkg, function(pkg) TRUE, expected = wrong)
  p$wait(60000)
  msg <- paste(conditionMessage(tryCatch(p$get_result(), error = identity)), collapse = "\n")
  expect_match(msg, normalizePath(wrong, winslash = "/"), fixed = TRUE)
  expect_match(msg, expected_writer_path(), fixed = TRUE)
  expect_true(isTRUE(start_writer(pkg, function(pkg) TRUE)$wait(60000)$get_result()))
})
