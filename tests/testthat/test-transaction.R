df <- fixture_df()

with_fault <- function(at, code) {
  withr::local_options(projectData.arrow.fault = list(at = at, mode = "error"))
  code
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

test_that("a writer that exits abruptly is rolled back by the next writer to a coherent previous state", {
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

sibling_manifest <- function(pkg) {
  dir.create(file.path(pkg, "inst", "extdata", "cells"), recursive = TRUE)
  dir.create(file.path(pkg, "inst", "projectData"))
  dir.create(file.path(pkg, "data"))
  cells <- "cells"
  save(cells, file = file.path(pkg, "data", "cells.rda"))
  writeLines(c(
    "ManifestVersion: 1", "",
    "Resource: cells", "Loader: projectData.Seurat::seurat", "Source: extdata/cells", "Objects: cells",
    "Title: Hand written title", "AdapterPackage: projectData.Seurat"
  ), file.path(pkg, "inst/projectData/manifest.dcf"))
}

test_that("a writer terminated mid-transaction is rolled back to one coherent previous version", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  sibling_manifest(pkg)
  save_quiet(df, "psms", package_dir = pkg)
  before <- fingerprint(pkg)
  for (at in c("after_place", "after_candidate")) {
    signal <- tempfile("signal-")
    p <- start_writer(pkg, function(pkg, at, signal) {
      options(projectData.arrow.fault = list(at = at, mode = "hang", signal = signal))
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE,
                                          access = "table"))
    }, list(at, signal))
    reached <- wait_for(signal, list(p))
    if (!reached) {
      p$kill()
      fail(paste0("the writer never reached '", at, "': ", paste(utils::tail(p$read_all_error(), 5L), collapse = " ")))
    }
    expect_true(p$is_alive())
    # Mid-transaction the package is visibly in flux, with a lock and a staging directory.
    expect_true(length(leftovers(pkg)) > 0L)
    p$kill()
    p$wait(30000)
    expect_false(p$is_alive())

    msgs <- capture_messages(write_arrow_manifest(pkg))
    expect_match(msgs, "rolled back an interrupted save", all = FALSE)
    expect_equal(leftovers(pkg), character())
    expect_equal(fingerprint(pkg), before)
    # Payload, placeholder and manifest agree on the previous version.
    expect_equal(names(open_saved(pkg, "psms")), names(df))
    expect_true(projectData.arrow:::is_our_placeholder(file.path(pkg, "data", "psms.rda"), "psms"))
    txt <- manifest_text(pkg)
    expect_true(all(c("Resource: cells", "Title: Hand written title", "Resource: psms",
                      "RecordedClass: Dataset") %in% txt))
  }
  save_quiet(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE)
  expect_equal(names(open_saved(pkg, "psms")), "x")
  expect_true("Title: Hand written title" %in% manifest_text(pkg))
})

test_that("concurrent writers released together are serialized and every save is registered", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  sibling_manifest(pkg)
  go <- tempfile("go-")
  names_ <- c("n1", "n2", "n3", "n4")
  procs <- lapply(names_, function(nm) {
    start_writer(pkg, function(pkg, nm, go) {
      # Barrier: every writer is up before any starts, so they genuinely contend for the lock.
      deadline <- Sys.time() + 60
      while (!file.exists(go) && Sys.time() < deadline) Sys.sleep(0.01)
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3, nm = nm), nm, package_dir = pkg))
      TRUE
    }, list(nm, go))
  })
  Sys.sleep(0.5)
  file.create(go)
  for (p in procs) p$wait(120000)
  expect_false(any(vapply(procs, function(p) p$is_alive(), NA)))
  expect_true(all(vapply(procs, function(p) isTRUE(p$get_result()), NA)))
  txt <- manifest_text(pkg)
  expect_equal(sort(sub("^Resource: ", "", grep("^Resource: ", txt, value = TRUE))), sort(c("cells", names_)))
  expect_true("Title: Hand written title" %in% txt)
  expect_equal(leftovers(pkg), character())
  expect_true(all(file.exists(file.path(pkg, "data", paste0(names_, ".rda")))))
  for (nm in names_) expect_equal(collect_any(open_saved(pkg, nm))$nm, rep(nm, 3L))
})

# ---- recovery that is interrupted and repeated ------------------------------------

overwrite_psms <- function(pkg) {
  suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE, access = "table"))
}

recover <- function(pkg) suppressMessages(write_arrow_manifest(pkg))

# A package holding two resources and another adapter's record, with `psms` saved.
saved_package <- function(env = parent.frame()) {
  pkg <- new_pkg(env = env)
  sibling_manifest(pkg)
  save_quiet(df, "psms", package_dir = pkg, partitioning = "charge")
  pkg
}

pre_save_state <- function(pkg) {
  list(
    all = fingerprint(pkg),
    payload = fingerprint_of(pkg, "inst/extdata/psms.pdarrow"),
    placeholder = fingerprint_of(pkg, "data/psms.rda"),
    manifest = fingerprint_of(pkg, "inst/projectData/manifest.dcf")
  )
}

expect_state <- function(pkg, before) {
  expect_equal(fingerprint_of(pkg, "inst/extdata/psms.pdarrow"), before$payload)
  expect_equal(fingerprint_of(pkg, "data/psms.rda"), before$placeholder)
  expect_equal(fingerprint_of(pkg, "inst/projectData/manifest.dcf"), before$manifest)
  expect_equal(fingerprint(pkg), before$all)
  expect_equal(leftovers(pkg), character())
}

test_that("recovery killed right after restoring the old resource can run again without losing it", {
  skip_if_not_installed("callr")
  # Version 0.0.0.9001 deleted the restored resource on the second attempt. Kill the
  # recovering process after each restored path (placeholder, then payload).
  for (point in list(list(at = "after_restore", nth = 1L), list(at = "after_restore", nth = 2L))) {
    pkg <- saved_package()
    before <- pre_save_state(pkg)
    kill_at(pkg, list(at = "after_place"), function(pkg) {
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE,
                                          access = "table"))
    })
    expect_true(length(leftovers(pkg)) > 0L)
    expect_false(identical(fingerprint(pkg), before$all))

    kill_at(pkg, point, function(pkg) suppressMessages(write_arrow_manifest(pkg)))
    # Interrupted again after the old resource came back: a stage and its journal still exist.
    expect_true(length(leftovers(pkg)) > 0L)

    msgs <- capture_messages(write_arrow_manifest(pkg))
    expect_match(msgs, "rolled back an interrupted save", all = FALSE)
    expect_state(pkg, before)
    expect_equal(nrow(collect_any(open_saved(pkg, "psms"))), nrow(df))
    expect_true(projectData.arrow:::is_our_placeholder(file.path(pkg, "data", "psms.rda"), "psms"))
    # And a later save completes.
    save_quiet(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE, access = "table")
    expect_equal(names(open_saved(pkg, "psms")), "x")
    expect_equal(leftovers(pkg), character())
  }
})

test_that("recovery restores a changed manifest from a verified backup, even when killed after doing so", {
  skip_if_not_installed("callr")
  pkg <- saved_package()
  save_quiet(df, "extra", package_dir = pkg)
  before <- pre_save_state(pkg)
  # Dying after the candidate manifest is in place means the manifest, as well as the files, must go back.
  kill_at(pkg, list(at = "before_commit"), function(pkg) {
    suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "newone", package_dir = pkg))
  })
  expect_false(identical(fingerprint_of(pkg, "inst/projectData/manifest.dcf"), before$manifest))
  kill_at(pkg, list(at = "after_restore_manifest"), function(pkg) suppressMessages(write_arrow_manifest(pkg)))
  expect_equal(fingerprint_of(pkg, "inst/projectData/manifest.dcf"), before$manifest)
  recover(pkg)
  expect_state(pkg, before)
  expect_false(dir.exists(res_dir(pkg, "newone")))
  expect_false(file.exists(file.path(pkg, "data", "newone.rda")))
})

test_that("a manifest backup that fails stops the transaction before the manifest is replaced", {
  pkg <- saved_package()
  save_quiet(df, "other", package_dir = pkg)
  before <- pre_save_state(pkg)
  withr::local_options(projectData.arrow.fault = list(at = "manifest_backup", mode = "fail"))
  expect_error(save_quiet(df[1:2, ], "psms", package_dir = pkg, overwrite = TRUE), "verified backup")
  expect_state(pkg, before)

  # The same through write_arrow_manifest(), which would otherwise rewrite the manifest.
  txt <- manifest_text(pkg)
  start <- which(txt == "Resource: other")
  writeLines(txt[-(start:(start + 6L))], file.path(pkg, "inst/projectData/manifest.dcf"))
  edited <- pre_save_state(pkg)
  expect_error(manifest_quiet(pkg), "verified backup")
  expect_state(pkg, edited)
  withr::local_options(projectData.arrow.fault = NULL)
  expect_equal(manifest_quiet(pkg)$status[[1L]], "added")
})

test_that("recovery leaves everything in place when the journal cannot be applied", {
  skip_if_not_installed("callr")
  pkg <- saved_package()
  before <- pre_save_state(pkg)
  kill_at(pkg, list(at = "after_place"), overwrite_psms)
  journal <- file.path(pkg, leftovers(pkg)[[1L]], "journal.tsv")
  good <- readLines(journal)

  bad_lines <- list(
    outside = "place\t../outside.rda",
    absolute = paste0("place\t", file.path(dirname(pkg), "outside.rda")),
    unlisted = "place\tR/precious.R",
    traversal = "mkdir\tdata/../../x",
    unknown = "frobnicate\tdata/psms.rda",
    arity = "backup\tdata/psms.rda",
    twice = "place\tdata/psms.rda",
    manifest = "manifest\tR/precious.R\tnone",
    backup_path = "backup\tdata/zz.rda\t../../zz"
  )
  for (nm in names(bad_lines)) {
    writeLines(c(good, bad_lines[[nm]]), journal)
    interrupted <- fingerprint(pkg)
    expect_error(recover(pkg), class = "projectData.arrow_recovery_error")
    # Not even the valid entries before the bad one were applied.
    expect_equal(fingerprint(pkg), interrupted, label = nm)
    expect_error(save_quiet(df, "another", package_dir = pkg), class = "projectData.arrow_recovery_error")
    expect_equal(fingerprint(pkg), interrupted, label = nm)
  }
  # A torn last line is not an error: its operation never started.
  cat(good, "place\tdata/ps", file = journal, sep = "\n")
  recover(pkg)
  expect_state(pkg, before)
})

test_that("an unrecognized journal format or package is left alone", {
  skip_if_not_installed("callr")
  pkg <- saved_package()
  before <- pre_save_state(pkg)
  kill_at(pkg, list(at = "after_place"), overwrite_psms)
  journal <- file.path(pkg, leftovers(pkg)[[1L]], "journal.tsv")
  good <- readLines(journal)
  for (edit in list(sub("\t2\t", "\t3\t", good[[1L]]), sub("\ttpkg$", "\tother", good[[1L]]))) {
    writeLines(c(edit, good[-1L]), journal)
    interrupted <- fingerprint(pkg)
    expect_error(recover(pkg), class = "projectData.arrow_recovery_error")
    expect_equal(fingerprint(pkg), interrupted)
  }
  writeLines(good, journal)
  recover(pkg)
  expect_state(pkg, before)
})

test_that("a journal entry that passes through a link out of the package is refused", {
  skip_if_not_installed("callr")
  skip_if_no_dir_links()
  pkg <- saved_package()
  kill_at(pkg, list(at = "after_place"), overwrite_psms)
  outside <- withr::local_tempdir()
  writeLines("victim", file.path(outside, "victim.rda"))
  local_dir_link(outside, file.path(pkg, "data", "escape"))
  journal <- file.path(pkg, leftovers(pkg)[[1L]], "journal.tsv")
  writeLines(c(readLines(journal), "place\tdata/escape/victim.rda"), journal)
  interrupted <- fingerprint(pkg)
  expect_error(recover(pkg), class = "projectData.arrow_recovery_error", regexp = "outside the package|link")
  expect_equal(fingerprint(pkg), interrupted)
  expect_equal(readLines(file.path(outside, "victim.rda")), "victim")
})

test_that("recovering a copied interrupted package changes only the copy", {
  skip_if_not_installed("callr")
  original <- saved_package()
  before <- pre_save_state(original)
  kill_at(original, list(at = "after_place"), overwrite_psms)
  interrupted <- fingerprint(original)

  copy_dir <- withr::local_tempdir()
  expect_true(all(file.copy(original, copy_dir, recursive = TRUE)))
  copy <- file.path(copy_dir, basename(original))
  expect_equal(fingerprint(copy), interrupted)

  msgs <- capture_messages(write_arrow_manifest(copy))
  expect_match(msgs, "rolled back an interrupted save", all = FALSE)
  expect_state(copy, before)
  # The original is exactly as the dead writer left it, stage and all.
  expect_equal(fingerprint(original), interrupted)
  expect_true(length(leftovers(original)) > 0L)
  recover(original)
  expect_state(original, before)
})

test_that("a journal with CRLF line endings is read the same as one with LF", {
  pkg <- new_pkg()
  root <- projectData.arrow:::real_path(pkg)
  stage <- file.path(root, paste0(projectData.arrow:::stage_prefix, "crlf"))
  dir.create(stage)
  lines <- c(paste("projectData.arrow-journal", "2", "tpkg", sep = "\t"), "committed")
  read_with <- function(eol) {
    writeBin(charToRaw(paste0(paste0(lines, eol), collapse = "")), file.path(stage, "journal.tsv"))
    projectData.arrow:::read_journal(root, stage)
  }
  lf <- read_with("\n")
  expect_null(lf$problem)
  expect_true(lf$committed)
  expect_equal(read_with("\r\n"), lf)
})

legacy_journal <- function(pkg, journal_for = pkg) {
  # A journal as written by 0.0.0.9001: absolute paths and no header.
  root <- projectData.arrow:::real_path(pkg)
  other <- projectData.arrow:::real_path(journal_for)
  stage <- file.path(root, ".projectData.arrow-stage-legacy")
  dir.create(file.path(stage, "backup"), recursive = TRUE)
  dest <- file.path(other, "inst/extdata/psms.pdarrow")
  backup <- file.path(other, ".projectData.arrow-stage-legacy/backup/1_psms.pdarrow")
  writeLines(c(paste("moved", dest, backup, sep = "\t"), paste("placed", dest, "", sep = "\t")),
             file.path(stage, "journal.tsv"))
  list(stage = stage, dest = dest, backup = backup)
}

test_that("an unfinished version 0.0.0.9001 journal is recovered only inside its own package", {
  pkg <- saved_package()
  before <- pre_save_state(pkg)
  root <- projectData.arrow:::real_path(pkg)
  j <- legacy_journal(pkg)
  # Its state: the old resource moved aside, a new one placed.
  file.rename(j$dest, file.path(j$stage, "backup", "1_psms.pdarrow"))
  dir.create(j$dest)
  writeLines("new", file.path(j$dest, "new.txt"))
  recover(pkg)
  expect_state(pkg, before)

  # Copied package: the journal still names the original's files, so it is not applied.
  original <- saved_package()
  copy_dir <- withr::local_tempdir()
  copy <- file.path(copy_dir, "copy")
  dir.create(copy)
  file.copy(list.files(original, all.files = TRUE, no.. = TRUE, full.names = TRUE), copy, recursive = TRUE)
  j <- legacy_journal(copy, journal_for = original)
  untouched_original <- fingerprint(original)
  interrupted <- fingerprint(copy)
  err <- expect_error(recover(copy), class = "projectData.arrow_recovery_error")
  expect_match(conditionMessage(err), "0.0.0.9001")
  expect_match(conditionMessage(err), "nothing was changed")
  expect_equal(fingerprint(copy), interrupted)
  expect_equal(fingerprint(original), untouched_original)
})

# ---- the package lock --------------------------------------------------------------

test_that("a live lock holder is waited for, with an informative timeout, and a dead one is not", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  root <- projectData.arrow:::real_path(pkg)
  ready <- tempfile("ready-")
  owner <- start_writer(pkg, function(pkg, ready) {
    lock <- projectData.arrow:::acquire_lock(projectData.arrow:::real_path(pkg))
    file.create(ready)
    Sys.sleep(600)
  }, list(ready))
  withr::defer(owner$kill())
  expect_true(wait_for(ready, list(owner)))

  withr::local_options(projectData.arrow.lock_timeout = 0.3)
  err <- expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_lock_error")
  expect_match(conditionMessage(err), ".projectData.arrow-lock", fixed = TRUE)
  expect_match(conditionMessage(err), "lock_timeout", fixed = TRUE)
  expect_error(manifest_quiet(pkg), class = "projectData.arrow_lock_error")
  expect_false(file.exists(file.path(pkg, "data", "psms.rda")))

  # The kernel releases the lock with the process; there is nothing to clean up.
  owner$kill()
  owner$wait(30000)
  expect_no_error(save_quiet(df, "psms", package_dir = pkg))
  # The lock file stays, and so does its identity across writers.
  lock_file <- file.path(root, ".projectData.arrow-lock")
  expect_true(file.exists(lock_file))
  id <- file.info(lock_file)$mtime
  save_quiet(df, "psms2", package_dir = pkg)
  expect_true(file.exists(lock_file))
  expect_equal(file.info(lock_file)$mtime, id)
})

test_that("a lock directory left by version 0.0.0.9001 is honoured while its owner lives and removed after", {
  pkg <- new_pkg()
  root <- projectData.arrow:::real_path(pkg)
  legacy <- file.path(root, ".projectData.arrow-lock")
  dir.create(legacy)
  writeLines(as.character(Sys.getpid()), file.path(legacy, "owner"))
  withr::local_options(projectData.arrow.lock_timeout = 0.3)
  expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_lock_error", regexp = "0.0.0.9001")
  writeLines("999999999", file.path(legacy, "owner"))
  expect_no_error(save_quiet(df, "psms", package_dir = pkg))
  expect_false(dir.exists(legacy))
  expect_true(file.exists(legacy))
})

test_that("two writers waiting on a killed owner both get in, one at a time, after it is recovered", {
  skip_if_not_installed("callr")
  pkg <- saved_package()
  before <- pre_save_state(pkg)
  owner_signal <- tempfile("owner-")
  owner <- start_writer(pkg, function(pkg, signal) {
    options(projectData.arrow.fault = list(at = "after_place", mode = "hang", signal = signal))
    suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE,
                                        access = "table"))
  }, list(owner_signal))
  withr::defer(owner$kill())
  expect_true(wait_for(owner_signal, list(owner)))

  trace <- tempfile("trace-")
  names_ <- c("n1", "n2")
  ready <- vapply(names_, function(nm) tempfile(paste0("ready-", nm, "-")), "")
  contenders <- Map(function(nm, flag) {
    start_writer(pkg, function(pkg, nm, flag, trace) {
      options(
        projectData.arrow.lock_timeout = 120,
        projectData.arrow.fault = list(
          list(at = "lock_waiting", mode = "signal", signal = flag),
          list(at = c("after_place", "before_commit"), mode = "trace", signal = trace, pause = 0.25)
        )
      )
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3, nm = nm), nm, package_dir = pkg))
      TRUE
    }, list(nm, flag, trace))
  }, names_, ready)
  withr::defer(for (p in contenders) p$kill())
  # Both are blocked on the lock before the owner dies.
  for (i in seq_along(ready)) expect_true(wait_for(ready[[i]], list(contenders[[i]])))
  expect_true(all(vapply(contenders, function(p) p$is_alive(), NA)))
  expect_false(file.exists(trace))

  owner$kill()
  owner$wait(30000)
  for (p in contenders) p$wait(120000)
  expect_true(all(vapply(contenders, function(p) isTRUE(p$get_result()), NA)))

  # Exclusive entry: each writer's two trace lines are adjacent.
  pids <- vapply(strsplit(trimws(readLines(trace)), " ", fixed = TRUE), `[`, "", 2L)
  expect_length(pids, 4L)
  expect_equal(pids[c(1L, 3L)], pids[c(2L, 4L)])
  expect_length(unique(pids), 2L)

  # The interrupted overwrite was undone, and both writers' changes survive.
  expect_equal(fingerprint_of(pkg, "inst/extdata/psms.pdarrow"), before$payload)
  expect_equal(fingerprint_of(pkg, "data/psms.rda"), before$placeholder)
  txt <- manifest_text(pkg)
  expect_equal(sort(sub("^Resource: ", "", grep("^Resource: ", txt, value = TRUE))), sort(c("cells", "psms", names_)))
  expect_true("Title: Hand written title" %in% txt)
  for (nm in names_) expect_equal(collect_any(open_saved(pkg, nm))$nm, rep(nm, 3L))
  expect_equal(leftovers(pkg), character())
})
