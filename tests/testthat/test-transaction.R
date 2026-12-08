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
      run_writer(pkg, function(pkg, at) {
        options(projectData.arrow.fault = list(at = at, mode = "exit"))
        suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE,
                                            access = "table"))
      }, list(at))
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

# ---- migration from the version 0.0.0.9001 lock directory ---------------------------

# A live "legacy writer": a process that owns the 0.0.0.9001 lock directory.
start_legacy_owner <- function(pkg, ready) {
  start_writer(pkg, function(pkg, ready) {
    legacy <- file.path(projectData.arrow:::real_path(pkg), ".projectData.arrow-lock")
    dir.create(legacy)
    writeLines(as.character(Sys.getpid()), file.path(legacy, "owner"))
    file.create(ready)
    Sys.sleep(600)
  }, list(ready))
}

test_that("two new-version writers wait for a live legacy owner, then enter one at a time and both writes survive", {
  skip_if_not_installed("callr")
  pkg <- new_pkg()
  root <- projectData.arrow:::real_path(pkg)
  legacy <- file.path(root, ".projectData.arrow-lock")
  owner_ready <- tempfile("owner-")
  owner <- start_legacy_owner(pkg, owner_ready)
  withr::defer(owner$kill())
  expect_true(wait_for(owner_ready, list(owner)))

  trace <- tempfile("trace-")
  names_ <- c("n1", "n2")
  # The first contender stalls longest between deciding the owner is dead and
  # removing the directory, so the second has finished migrating, holds the lock
  # and is inside its transaction when the first resumes.
  dead_pause <- c(n1 = 1.5, n2 = 0.3)
  ready <- vapply(names_, function(nm) tempfile(paste0("ready-", nm, "-")), "")
  contenders <- Map(function(nm, flag) {
    start_writer(pkg, function(pkg, nm, flag, trace, dead_pause) {
      options(
        projectData.arrow.lock_timeout = 120,
        projectData.arrow.fault = list(
          list(at = "lock_waiting", mode = "signal", signal = flag),
          list(at = "legacy_owner_dead", mode = "trace", signal = trace, pause = dead_pause),
          list(at = c("recovery_start", "before_commit"), mode = "trace", signal = trace),
          list(at = "after_place", mode = "trace", signal = trace, pause = 2.5)
        )
      )
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3, nm = nm), nm, package_dir = pkg))
      TRUE
    }, list(nm, flag, trace, dead_pause[[nm]]))
  }, names_, ready)
  withr::defer(for (p in contenders) p$kill())

  # Both writers are inside lock acquisition, blocked on the live owner, before it exits.
  for (i in seq_along(ready)) expect_true(wait_for(ready[[i]], list(contenders[[i]])))
  Sys.sleep(0.5)
  expect_true(all(vapply(contenders, function(p) p$is_alive(), NA)))
  expect_false(file.exists(trace))
  expect_true(dir.exists(legacy))
  expect_false(file.exists(file.path(pkg, "data", "n1.rda")) || file.exists(file.path(pkg, "data", "n2.rda")))

  owner$kill()
  owner$wait(30000)
  for (p in contenders) p$wait(120000)
  expect_true(all(vapply(contenders, function(p) isTRUE(p$get_result()), NA)))

  # Both resumed from the stall after the first migration, and the stalled one
  # did not disturb the lock file: each writer's recovery and commit lines are adjacent.
  lines <- strsplit(trimws(readLines(trace)), " ", fixed = TRUE)
  expect_equal(sum(vapply(lines, `[`, "", 1L) == "legacy_owner_dead"), 2L)
  entered <- Filter(function(l) l[[1L]] != "legacy_owner_dead", lines)
  expect_equal(vapply(entered, `[`, "", 1L), rep(c("recovery_start", "after_place", "before_commit"), 2L))
  pids <- vapply(entered, `[`, "", 2L)
  expect_equal(pids[1:3], rep(pids[[1L]], 3L))
  expect_equal(pids[4:6], rep(pids[[4L]], 3L))
  expect_false(identical(pids[[1L]], pids[[4L]]))

  expect_false(dir.exists(legacy))
  expect_true(file.exists(legacy))
  expect_equal(leftovers(pkg), character())
  txt <- manifest_text(pkg)
  expect_equal(sort(sub("^Resource: ", "", grep("^Resource: ", txt, value = TRUE))), sort(names_))
  for (nm in names_) expect_equal(collect_any(open_saved(pkg, nm))$nm, rep(nm, 3L))
})

test_that("a legacy lock directory whose owner cannot be established is reported as such and left in place", {
  withr::local_options(projectData.arrow.lock_timeout = 0.3)
  for (owner_file in list(NULL, "not-a-pid", "")) {
    pkg <- new_pkg()
    legacy <- file.path(projectData.arrow:::real_path(pkg), ".projectData.arrow-lock")
    dir.create(legacy)
    if (!is.null(owner_file)) writeLines(owner_file, file.path(legacy, "owner"))
    err <- expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_lock_error")
    expect_match(conditionMessage(err), "owner could not be established")
    expect_match(conditionMessage(err), "0.0.0.9001", fixed = TRUE)
    expect_match(conditionMessage(err), file.path(legacy, "owner"), fixed = TRUE)
    expect_no_match(conditionMessage(err), "still running")
    expect_true(dir.exists(legacy))
    expect_false(file.exists(file.path(pkg, "data", "psms.rda")))
  }
  # A live owner is named instead.
  pkg <- new_pkg()
  legacy <- file.path(projectData.arrow:::real_path(pkg), ".projectData.arrow-lock")
  dir.create(legacy)
  writeLines(as.character(Sys.getpid()), file.path(legacy, "owner"))
  err <- expect_error(save_quiet(df, "psms", package_dir = pkg), class = "projectData.arrow_lock_error")
  expect_match(conditionMessage(err), paste0("process ", Sys.getpid(), ", which is still running"))
})

# ---- re-entry from the same process ---------------------------------------------------

# Calls `nested()` from a message handler of a save, that is, while the save holds the lock.
save_with_nested <- function(pkg, nested, name = "outer") {
  suppressMessages(withCallingHandlers(
    save_arrow_dataset(data.frame(x = 1:3), name, package_dir = pkg),
    message = function(m) nested(m)
  ))
}

test_that("a condition handler cannot re-enter a write on the package that is being written", {
  pkg <- new_pkg()
  seen <- list()
  nested <- function(m) {
    if (length(seen)) return()
    before <- fingerprint(pkg)
    seen <<- list(
      save = tryCatch(save_arrow_dataset(data.frame(y = 1), "inner", package_dir = pkg), error = identity),
      manifest = tryCatch(write_arrow_manifest(pkg, prune_stale = TRUE), error = identity),
      unchanged = identical(before, fingerprint(pkg))
    )
  }
  expect_no_error(save_with_nested(pkg, nested))
  expect_s3_class(seen$save, "projectData.arrow_reentrant_lock_error")
  expect_s3_class(seen$manifest, "projectData.arrow_reentrant_lock_error")
  expect_s3_class(seen$save, "projectData.arrow_lock_error")
  expect_true(seen$unchanged)
  # The outer transaction committed as one coherent unit.
  expect_equal(sub("^Resource: ", "", grep("^Resource: ", manifest_text(pkg), value = TRUE)), "outer")
  expect_equal(collect_any(open_saved(pkg, "outer"))$x, 1:3)
  expect_false(file.exists(file.path(pkg, "data", "inner.rda")))
  expect_equal(leftovers(pkg), character())
  # The nested refusal did not release the outer lock early or leave it held.
  expect_no_error(save_quiet(df, "later", package_dir = pkg))
})

test_that("a re-entrant write through a symbolic link to the package is refused too", {
  skip_if_no_dir_links()
  pkg <- new_pkg()
  link <- file.path(dirname(pkg), "linked")
  expect_true(local_dir_link(pkg, link))
  err <- NULL
  nested <- function(m) {
    if (is.null(err)) err <<- tryCatch(manifest_quiet(link), error = identity)
  }
  expect_no_error(save_with_nested(pkg, nested))
  expect_s3_class(err, "projectData.arrow_reentrant_lock_error")
})

test_that("a different package can be written from inside a write, and writes work after an outer error", {
  pkg <- new_pkg()
  other <- new_pkg("other")
  done <- FALSE
  nested <- function(m) {
    if (!done) {
      done <<- TRUE
      save_quiet(df, "psms", package_dir = other)
    }
  }
  expect_no_error(save_with_nested(pkg, nested))
  expect_true(file.exists(file.path(other, "data", "psms.rda")))
  expect_true(file.exists(file.path(pkg, "data", "outer.rda")))

  # An error escaping the handler aborts the outer write; the lock is not left held.
  boom <- function(m) stop("boom")
  expect_error(save_with_nested(pkg, boom, name = "second"), "boom")
  expect_no_error(save_quiet(df, "third", package_dir = pkg))
  expect_true(file.exists(file.path(pkg, "data", "third.rda")))
  expect_equal(leftovers(pkg), character())

  # So does an error inside the transaction itself.
  with_fault("before_commit", expect_error(save_quiet(df, "fourth", package_dir = pkg)))
  expect_no_error(save_quiet(df, "fourth", package_dir = pkg))
  expect_no_error(manifest_quiet(other))
})

# An ordinary R interrupt unwinds the writer, running its on.exit() handlers, and
# leaves the process alive; killing the process runs nothing. Only the former
# could delete the stage that holds the backups.
interrupt_pkg <- function(scenario, env = parent.frame()) {
  pkg <- new_pkg(env = env)
  sibling_manifest(pkg)
  save_quiet(fixture_df(), "psms", package_dir = pkg)
  if (identical(scenario, "manifest")) {
    # Leave the resource and placeholder unregistered, so reconciling has work to do.
    txt <- manifest_text(pkg)
    writeLines(txt[seq_len(match("Resource: psms", txt) - 2L)], file.path(pkg, "inst/projectData/manifest.dcf"))
  }
  pkg
}

interrupted_child_body <- function(pkg, scenario, signal, status, real) {
  options(projectData.arrow.fault = list(
    at = if (identical(scenario, "save")) "after_place" else "before_commit",
    mode = if (real) "hang" else "interrupt", signal = signal
  ))
  outcome <- tryCatch({
    if (identical(scenario, "save")) {
      suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE,
                                          access = "table"))
    } else {
      suppressMessages(write_arrow_manifest(pkg))
    }
    "completed"
  }, interrupt = function(e) "interrupted")
  # Reached only after the writer's on.exit() handlers have run, in a live process.
  left <- setdiff(list.files(pkg, all.files = TRUE, pattern = "^\\.projectData\\.arrow-"), ".projectData.arrow-lock")
  saveRDS(list(outcome = outcome, pid = Sys.getpid(), locks_held = length(ls(projectData.arrow:::held_locks)),
               stage_left = length(left)), status)
  Sys.sleep(600)
}

for (scenario in c("save", "manifest")) {
  test_that(paste0("an interrupt during the commit of the ", scenario, " writer leaves a stage that recovery rolls back"), {
    skip_if_not_installed("callr")
    pkg <- interrupt_pkg(scenario)
    before <- fingerprint(pkg)
    real <- !is_windows() && !nzchar(Sys.getenv("PDARROW_SIMULATE_INTERRUPT"))
    signal <- tempfile("signal-")
    status <- tempfile("status-", fileext = ".rds")
    p <- start_writer(pkg, interrupted_child_body, list(scenario, signal, status, real))
    withr::defer(p$kill())
    if (!wait_for(signal, list(p))) {
      fail(paste0("the writer never reached the commit: ", paste(utils::tail(p$read_all_error(), 5L), collapse = " ")))
    }
    # A simulated interrupt fires at once, so there is no paused state to observe.
    if (real) {
      expect_true(p$is_alive())
      expect_false(identical(fingerprint(pkg), before))
      expect_error(projectData.arrow:::acquire_lock(pkg, timeout = 0.3), class = "projectData.arrow_lock_error")
      p$interrupt()
    }
    expect_true(wait_for(status, list(p)))
    got <- readRDS(status)
    # The condition was caught outside the writer, so its on.exit() ran and the process lived on.
    expect_equal(got$outcome, "interrupted")
    expect_equal(got$pid, p$get_pid())
    expect_true(p$is_alive())
    expect_equal(got$locks_held, 0L)
    expect_gt(got$stage_left, 0L)
    expect_gt(length(leftovers(pkg)), 0L)

    # Another writer takes the lock the interrupted one released, and recovers.
    lock <- projectData.arrow:::acquire_lock(pkg, timeout = 5)
    msgs <- tryCatch(capture_messages(projectData.arrow:::recover_interrupted(pkg)),
                     finally = projectData.arrow:::release_lock(lock))
    expect_match(msgs, "rolled back an interrupted save", all = FALSE)
    expect_equal(fingerprint(pkg), before)
    expect_equal(leftovers(pkg), character())
    expect_same_rows(open_saved(pkg, "psms"), fixture_df(), by = "id")
    expect_true(projectData.arrow:::is_our_placeholder(file.path(pkg, "data", "psms.rda"), "psms"))
    expect_true("Title: Hand written title" %in% manifest_text(pkg))

    p$kill()
    save_quiet(data.frame(x = 1:3), "psms", package_dir = pkg, overwrite = TRUE)
    expect_equal(names(open_saved(pkg, "psms")), "x")
    manifest_quiet(pkg)
    expect_true("Resource: psms" %in% manifest_text(pkg))
  })
}

# ---- manifest restoration must not touch files it does not own ------------------------

read_bytes <- function(path) readBin(path, "raw", file.size(path))

# A saved package whose next save is killed after it replaced the manifest. A
# sentinel sits where the old restore step used to write its scratch copy.
interrupted_manifest_package <- function(env = parent.frame()) {
  pkg <- saved_package(env = env)
  manifest <- file.path(pkg, "inst", "projectData", "manifest.dcf")
  sentinel <- paste0(manifest, ".restore")
  writeLines("not a manifest: belongs to someone else", sentinel)
  original <- read_bytes(manifest)
  sentinel_bytes <- read_bytes(sentinel)
  kill_at(pkg, list(at = "before_commit"), function(pkg) {
    suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "newone", package_dir = pkg))
  })
  # Otherwise the checksum fast path skips the restore code under test.
  expect_false(identical(read_bytes(manifest), original))
  list(pkg = pkg, manifest = manifest, sentinel = sentinel, original = original, sentinel_bytes = sentinel_bytes)
}

test_that("restoring the manifest leaves an unrelated file at the old scratch path alone", {
  skip_if_not_installed("callr")
  s <- interrupted_manifest_package()
  recover(s$pkg)
  expect_identical(read_bytes(s$manifest), s$original)
  expect_true(file.exists(s$sentinel))
  expect_identical(read_bytes(s$sentinel), s$sentinel_bytes)
  expect_equal(leftovers(s$pkg), character())
  expect_false(dir.exists(res_dir(s$pkg, "newone")))
  # No scratch copy of ours is left beside the manifest.
  expect_equal(sort(list.files(dirname(s$manifest), all.files = TRUE, no.. = TRUE)),
               c("manifest.dcf", "manifest.dcf.restore"))
})

test_that("a failed manifest restore removes only its own scratch file and keeps the journal and backup", {
  skip_if_not_installed("callr")
  for (stepping in c("manifest_restore_copy", "manifest_restore_rename")) {
    s <- interrupted_manifest_package()
    withr::with_options(list(projectData.arrow.fault = list(at = stepping, mode = "fail")), {
      expect_error(recover(s$pkg), class = "projectData.arrow_recovery_error")
    })
    # Other undo steps still run; only the scratch file of the failed attempt must be gone.
    expect_equal(sort(list.files(dirname(s$manifest), all.files = TRUE, no.. = TRUE)),
                 c("manifest.dcf", "manifest.dcf.restore"), label = stepping)
    expect_identical(read_bytes(s$sentinel), s$sentinel_bytes)
    stage <- file.path(s$pkg, leftovers(s$pkg))
    expect_length(stage, 1L)
    expect_true(file.exists(file.path(stage, "journal.tsv")))
    expect_true(file.exists(file.path(stage, "backup", "manifest.dcf")))
    # A later writer finishes the job.
    recover(s$pkg)
    expect_identical(read_bytes(s$manifest), s$original)
    expect_identical(read_bytes(s$sentinel), s$sentinel_bytes)
    expect_equal(leftovers(s$pkg), character())
  }
})

test_that("manifest restoration killed after the scratch copy is replayed by the next writer", {
  skip_if_not_installed("callr")
  s <- interrupted_manifest_package()
  kill_at(s$pkg, list(at = "after_restore_manifest"), function(pkg) suppressMessages(write_arrow_manifest(pkg)))
  expect_identical(read_bytes(s$manifest), s$original)
  recover(s$pkg)
  recover(s$pkg)
  expect_identical(read_bytes(s$manifest), s$original)
  expect_identical(read_bytes(s$sentinel), s$sentinel_bytes)
  expect_equal(leftovers(s$pkg), character())
})

# ---- manifest restoration killed between the verified copy and the rename ------------------

dir_state <- function(dir) {
  files <- list.files(dir, recursive = TRUE, all.files = TRUE, include.dirs = TRUE, no.. = TRUE)
  stats::setNames(unname(tools::md5sum(file.path(dir, files))), files)
}

test_that("manifest restoration killed before the rename leaves nothing behind in inst/projectData", {
  skip_if_not_installed("callr")
  pkg <- saved_package()
  dir <- file.path(pkg, "inst", "projectData")
  manifest <- file.path(dir, "manifest.dcf")
  sentinels <- c(file.path(dir, "manifest.dcf.restore"), file.path(dir, "manifest.dcf.restore-keep"))
  writeLines("package author file one", sentinels[[1L]])
  writeLines("package author file two", sentinels[[2L]])
  original <- read_bytes(manifest)
  sentinel_bytes <- lapply(sentinels, read_bytes)
  baseline <- dir_state(dir)
  baseline_pkg <- fingerprint(pkg)

  kill_at(pkg, list(at = "before_commit"), function(pkg) {
    suppressMessages(save_arrow_dataset(data.frame(x = 1:3), "newone", package_dir = pkg))
  })
  # The manifest was really replaced, so the checksum fast path cannot skip restoration.
  expect_false(identical(read_bytes(manifest), original))

  kill_at(pkg, list(at = "before_restore_rename"), function(pkg) suppressMessages(write_arrow_manifest(pkg)))
  expect_false(identical(read_bytes(manifest), original))
  stage <- file.path(pkg, leftovers(pkg))
  expect_length(stage, 1L)
  expect_true(file.exists(file.path(stage, projectData.arrow:::restore_scratch_name)))
  expect_true(file.exists(file.path(stage, "backup", "manifest.dcf")))
  # The abandoned copy is in the stage, not beside the manifest.
  expect_setequal(names(dir_state(dir)), c(names(baseline), character()))

  recover(pkg)
  expect_identical(read_bytes(manifest), original)
  for (i in 1:2) expect_identical(read_bytes(sentinels[[i]]), sentinel_bytes[[i]])
  expect_equal(dir_state(dir), baseline)
  expect_equal(leftovers(pkg), character())
  expect_false(dir.exists(res_dir(pkg, "newone")))
  expect_equal(fingerprint(pkg), baseline_pkg)

  recover(pkg)
  expect_equal(dir_state(dir), baseline)
  expect_equal(fingerprint(pkg), baseline_pkg)
  expect_equal(leftovers(pkg), character())
})

test_that("a stale partial scratch copy in the stage is replaced on retry", {
  skip_if_not_installed("callr")
  s <- interrupted_manifest_package()
  stage <- file.path(s$pkg, leftovers(s$pkg))
  writeLines("partial", file.path(stage, projectData.arrow:::restore_scratch_name))
  recover(s$pkg)
  expect_identical(read_bytes(s$manifest), s$original)
  expect_equal(leftovers(s$pkg), character())
})

# ---- pruning the last manifest record across filesystems ----------------------------------

# One stale Arrow record is the whole manifest, so a prune deletes the manifest
# file. An author-owned file beside it keeps inst/projectData in existence.
last_record_package <- function(env = parent.frame()) {
  pkg <- new_pkg(env = env)
  save_quiet(df, "only", package_dir = pkg)
  unlink(res_dir(pkg, "only"), recursive = TRUE)
  dir <- file.path(pkg, "inst", "projectData")
  sentinel <- file.path(dir, "author-notes.txt")
  writeLines("author file: not ours to touch", sentinel)
  manifest <- file.path(dir, "manifest.dcf")
  list(pkg = pkg, manifest = manifest, sentinel = sentinel, original = read_bytes(manifest),
       sentinel_bytes = read_bytes(sentinel), state = fingerprint(pkg))
}

prune_last <- function(pkg) suppressMessages(write_arrow_manifest(pkg, prune_stale = TRUE))

# Kills a pruning writer after it removed the only manifest and before it recorded
# the commit.
kill_prune_after_removal <- function(s) {
  kill_at(s$pkg, list(at = "before_commit"), prune_last)
  expect_false(file.exists(s$manifest))
  stage <- file.path(s$pkg, leftovers(s$pkg))
  expect_length(stage, 1L)
  expect_true(file.exists(file.path(stage, "journal.tsv")))
  stage
}

expect_untouched <- function(s) {
  expect_identical(read_bytes(s$manifest), s$original)
  expect_identical(read_bytes(s$sentinel), s$sentinel_bytes)
  expect_equal(leftovers(s$pkg), character())
  expect_equal(fingerprint(s$pkg), s$state)
}

# Recovery finishing is followed by the ordinary stale-record refusal, since the
# restored manifest still lists a record whose files are missing.
recover_last <- function(s) {
  msgs <- capture_messages(expect_error(write_arrow_manifest(s$pkg), class = "projectData.arrow_stale_manifest"))
  expect_match(msgs, "rolled back an interrupted save", all = FALSE)
}

test_that("pruning the last record refuses when the manifest cannot be moved into the stage, and loses nothing", {
  # The fault makes the rename into the stage fail as it does across filesystems
  # (EXDEV), so this runs on every platform.
  s <- last_record_package()
  withr::with_options(list(projectData.arrow.fault = list(at = "manifest_move_aside", mode = "fail")), {
    expect_error(prune_last(s$pkg), "same\\s+filesystem")
  })
  expect_untouched(s)
  # The next writer is not stranded in recovery.
  expect_error(write_arrow_manifest(s$pkg), class = "projectData.arrow_stale_manifest")
  expect_untouched(s)
  # And once the rename works again, the prune goes through and keeps the author's file.
  prune_last(s$pkg)
  expect_false(file.exists(s$manifest))
  expect_identical(read_bytes(s$sentinel), s$sentinel_bytes)
  expect_equal(leftovers(s$pkg), character())
})

test_that("a writer killed after removing the last manifest is recovered by the next writer (single filesystem)", {
  skip_if_not_installed("callr")
  s <- last_record_package()
  stage <- kill_prune_after_removal(s)
  # The deletion was a rename into the stage, so the original is still there.
  expect_identical(read_bytes(file.path(stage, projectData.arrow:::removed_manifest_name)), s$original)
  expect_true(file.exists(file.path(stage, "backup", "manifest.dcf")))
  recover_last(s)
  expect_untouched(s)
  expect_error(write_arrow_manifest(s$pkg), class = "projectData.arrow_stale_manifest")
  expect_untouched(s)
})

# The writer reports canonical paths, so the expected paths are normalized the
# same way. With `through_link`, the writer is called with a symbolic link to the package.
expect_manual_recovery_of_9006_journal <- function(through_link = FALSE) {
  s <- last_record_package()
  stage <- kill_prune_after_removal(s)
  # 0.0.0.9006 deleted the manifest outright, so no copy of it was in the stage.
  file.remove(file.path(stage, projectData.arrow:::removed_manifest_name))
  backup <- file.path(stage, "backup", "manifest.dcf")
  expected_backup <- normalizePath(backup, winslash = "/", mustWork = TRUE)
  expected_manifest <- file.path(normalizePath(dirname(s$manifest), winslash = "/", mustWork = TRUE),
                                 basename(s$manifest))
  target <- s$pkg
  if (through_link) {
    target <- file.path(dirname(s$pkg), "alias")
    expect_true(local_dir_link(s$pkg, target))
  }
  # The restore rename fails as it does across filesystems; every writer fails the same way.
  for (i in 1:2) {
    withr::with_options(list(projectData.arrow.fault = list(at = "manifest_restore_rename", mode = "fail")), {
      err <- expect_error(write_arrow_manifest(target), class = "projectData.arrow_recovery_error")
      expect_match(conditionMessage(err), expected_backup, fixed = TRUE)
      expect_match(conditionMessage(err), expected_manifest, fixed = TRUE)
      expect_match(conditionMessage(err), "keep the staging directory, and rerun write_arrow_manifest()", fixed = TRUE)
    })
    expect_false(file.exists(s$manifest))
    expect_identical(read_bytes(backup), s$original)
    expect_true(file.exists(file.path(stage, "journal.tsv")))
    expect_identical(read_bytes(s$sentinel), s$sentinel_bytes)
  }
  # By hand: copy the backup to the manifest path (a copy works across filesystems)...
  expect_true(file.copy(backup, s$manifest))
  expect_identical(read_bytes(s$manifest), s$original)
  # ...keep the stage and rerun the writer. It finds the manifest matching its journal and cleans up.
  expect_true(dir.exists(stage))
  msgs <- capture_messages(expect_error(write_arrow_manifest(target), class = "projectData.arrow_stale_manifest"))
  expect_match(msgs, "rolled back an interrupted save", all = FALSE)
  expect_untouched(s)
}

test_that("a journal from 0.0.0.9006 left with the manifest absent keeps its backup and recovers by hand", {
  skip_if_not_installed("callr")
  expect_manual_recovery_of_9006_journal()
})

test_that("the same recovery reports canonical paths when the package is reached through a symbolic link", {
  skip_if_not_installed("callr")
  skip_if_no_dir_links()
  expect_manual_recovery_of_9006_journal(through_link = TRUE)
})

# A real split layout: inst/projectData is a tmpfs mount inside an unprivileged
# user and mount namespace (unshare -Urm), so no root access is needed. Linux only.
split_fs_available <- function() {
  if (Sys.info()[["sysname"]] != "Linux" || !nzchar(Sys.which("unshare")) || !nzchar(Sys.which("stat"))) return(FALSE)
  mountpoint <- withr::local_tempdir(tmpdir = split_fs_tmp())
  probe <- processx::run("unshare", c("-Urm", "mount", "-t", "tmpfs", "tmpfs", mountpoint),
                         env = c("current", TMPDIR = split_fs_tmp()), error_on_status = FALSE)
  identical(probe$status, 0L)
}

# Where the harness keeps its temporary directories; tests point it at an owned
# directory to check that nothing is left behind.
split_fs_tmp <- function() getOption("projectData.arrow.test_tmp", tempdir())

# Runs `body(pkg, ...)` in a fresh R process whose inst/projectData is on its own
# filesystem, with the directory's contents carried over. Returns the body's value.
# The child must load the adapter at `expected` before the body runs.
in_split_fs <- function(pkg, body, args = list(), expected = expected_writer_path()) {
  environment(body) <- globalenv()
  dir <- withr::local_tempdir(tmpdir = split_fs_tmp())
  input <- file.path(dir, "in.rds")
  output <- file.path(dir, "out.rds")
  script <- file.path(dir, "run.R")
  saveRDS(list(body = body, pkg = pkg, args = args, check = check_child_adapter,
               expected = expected), input)
  writeLines(c(
    "a <- commandArgs(TRUE)",
    "src <- Sys.getenv('PDARROW_SRC')",
    "if (nzchar(src)) pkgload::load_all(src, quiet = TRUE) else library(projectData.arrow)",
    "x <- readRDS(a[1])",
    "x$check(x$expected)",
    "saveRDS(do.call(x$body, c(list(x$pkg), x$args)), a[2])"
  ), script)
  mount <- paste(
    'd="$1/inst/projectData"; t="$2"',
    'cp -a "$d" "$t" || exit 98',
    'mount -t tmpfs tmpfs "$d" || exit 99',
    'cp -a "$t/." "$d/" || exit 98',
    '[ "$(stat -c %d "$d")" != "$(stat -c %d "$1")" ] || exit 99',
    'shift 2; exec "$@"',
    sep = "; "
  )
  rscript <- file.path(R.home("bin"), "Rscript")
  res <- processx::run(
    "unshare", c("-Urm", "sh", "-c", mount, "sh", pkg, file.path(dir, "fixture"), rscript, script, input, output),
    env = c("current", R_LIBS = paste(.libPaths(), collapse = .Platform$path.sep), child_env(),
            # The child's R tempdir lives in `dir`, so it is removed even if the child is killed.
            TMPDIR = dir),
    error_on_status = FALSE
  )
  skip_if(res$status %in% c(98L, 99L), "could not set up a separate filesystem at inst/projectData on this runner")
  if (!identical(res$status, 0L)) {
    fail(paste0("the split-filesystem child failed: ", res$stderr))
    return(invisible(NULL))
  }
  readRDS(output)
}

test_that("the split-filesystem harness leaves nothing behind after a successful or failed child", {
  skip_if_not_installed("callr")
  skip_if_not_installed("processx")
  owned <- withr::local_tempdir()
  withr::local_options(projectData.arrow.test_tmp = owned)
  available <- split_fs_available()
  expect_length(list.files(owned, all.files = TRUE, no.. = TRUE), 0L)
  skip_if_not(available, "unprivileged mount namespaces are not available here")
  s <- last_record_package()

  ok <- in_split_fs(s$pkg, function(pkg) "projectData.arrow" %in% loadedNamespaces())
  expect_true(ok)
  expect_length(list.files(owned, all.files = TRUE, no.. = TRUE), 0L)

  expect_failure(in_split_fs(s$pkg, function(pkg) stop("boom")), "boom")
  expect_length(list.files(owned, all.files = TRUE, no.. = TRUE), 0L)
  expect_untouched(s)

  # A child killed outright runs no cleanup of its own, so its R tempdir must not outlive the helper.
  skip_if(is_windows())
  report <- file.path(withr::local_tempdir(), "child-tempfile")
  expect_failure(
    in_split_fs(s$pkg, function(pkg, report) {
      scratch <- file.path(tempdir(), "scratch.txt")
      writeLines("left by the child", scratch)
      # Report the canonical path: TMPDIR may reach tempdir() through a symlink.
      writeLines(normalizePath(scratch, winslash = "/", mustWork = TRUE), report)
      tools::pskill(Sys.getpid(), tools::SIGKILL)
      Sys.sleep(60)
    }, args = list(report = report)),
    "split-filesystem child failed"
  )
  expect_true(file.exists(report))
  reported <- readLines(report)
  expect_true(startsWith(reported, paste0(normalizePath(owned, winslash = "/", mustWork = TRUE), "/")))
  expect_false(file.exists(reported))
  expect_length(list.files(owned, all.files = TRUE, no.. = TRUE), 0L)
  expect_untouched(s)
})

test_that("the split-filesystem child must load the expected adapter before its body runs", {
  skip_if_not_installed("callr")
  skip_if_not_installed("processx")
  skip_if_not(split_fs_available(), "unprivileged mount namespaces are not available here")
  s <- last_record_package()
  marker <- file.path(withr::local_tempdir(), "ran")
  ran <- in_split_fs(s$pkg, function(pkg, marker) {
    file.create(marker)
    getNamespaceInfo(asNamespace("projectData.arrow"), "path")
  }, args = list(marker = marker))
  expect_identical(normalizePath(ran, winslash = "/"), expected_writer_path())
  expect_error(check_child_adapter(file.path(tempdir(), "elsewhere")), "was expected")
  expect_true(file.exists(marker))
})

test_that("a child that loaded a different build than expected is rejected before its body runs", {
  skip_if_not_installed("callr")
  skip_if_not_installed("processx")
  skip_if_not(split_fs_available(), "unprivileged mount namespaces are not available here")
  s <- last_record_package()
  marker <- file.path(withr::local_tempdir(), "ran")
  wrong <- file.path(withr::local_tempdir(), "some-other-build")
  expect_failure(
    in_split_fs(s$pkg, function(pkg, marker) file.create(marker), args = list(marker = marker), expected = wrong),
    "was expected"
  )
  expect_false(file.exists(marker))
  expect_untouched(s)
})

test_that("on a real split filesystem, pruning the last record is refused and loses nothing", {
  skip_if_not_installed("callr")
  skip_if_not_installed("processx")
  skip_if_not(split_fs_available(), "unprivileged mount namespaces are not available here")
  s <- last_record_package()
  got <- in_split_fs(s$pkg, function(pkg) {
    rb <- function(p) readBin(p, "raw", file.size(p))
    manifest <- file.path(pkg, "inst", "projectData", "manifest.dcf")
    sentinel <- file.path(pkg, "inst", "projectData", "author-notes.txt")
    before <- list(manifest = rb(manifest), sentinel = rb(sentinel))
    first <- tryCatch(suppressMessages(write_arrow_manifest(pkg, prune_stale = TRUE)), error = function(e) e)
    second <- tryCatch(suppressMessages(write_arrow_manifest(pkg)), error = function(e) e)
    list(
      first_message = conditionMessage(first), second_class = class(second),
      manifest_same = identical(rb(manifest), before$manifest), sentinel_same = identical(rb(sentinel), before$sentinel),
      leftovers = setdiff(list.files(pkg, all.files = TRUE, no.. = TRUE, pattern = "^\\.projectData\\.arrow-"),
                          ".projectData.arrow-lock")
    )
  })
  expect_match(got$first_message, "same\\s+filesystem")
  expect_true(got$manifest_same)
  expect_true(got$sentinel_same)
  expect_equal(got$leftovers, character())
  expect_true("projectData.arrow_stale_manifest" %in% got$second_class)
  expect_untouched(s)
})

test_that("on a real split filesystem, a 0.0.0.9006 journal with the manifest absent is recovered by copying the backup", {
  skip_if_not_installed("callr")
  skip_if_not_installed("processx")
  skip_if_not(split_fs_available(), "unprivileged mount namespaces are not available here")
  s <- last_record_package()
  stage <- kill_prune_after_removal(s)
  file.remove(file.path(stage, projectData.arrow:::removed_manifest_name))
  got <- in_split_fs(s$pkg, function(pkg) {
    rb <- function(p) readBin(p, "raw", file.size(p))
    manifest <- file.path(pkg, "inst", "projectData", "manifest.dcf")
    stage <- list.files(pkg, all.files = TRUE, full.names = TRUE, pattern = "^\\.projectData\\.arrow-stage-")
    backup <- file.path(stage, "backup", "manifest.dcf")
    original <- rb(backup)
    attempt <- function() tryCatch(suppressMessages(write_arrow_manifest(pkg)), error = function(e) class(e))
    first <- attempt()
    second <- attempt()
    kept <- list(absent = !file.exists(manifest), backup_same = identical(rb(backup), original),
                 journal = file.exists(file.path(stage, "journal.tsv")))
    copied <- file.copy(backup, manifest)
    third <- attempt()
    list(first = first, second = second, kept = kept, copied = copied, third = third,
         restored = identical(rb(manifest), original),
         leftovers = setdiff(list.files(pkg, all.files = TRUE, no.. = TRUE, pattern = "^\\.projectData\\.arrow-"),
                             ".projectData.arrow-lock"))
  })
  expect_true("projectData.arrow_recovery_error" %in% got$first)
  expect_true("projectData.arrow_recovery_error" %in% got$second)
  expect_equal(got$kept, list(absent = TRUE, backup_same = TRUE, journal = TRUE))
  expect_true(got$copied)
  expect_true("projectData.arrow_stale_manifest" %in% got$third)
  expect_true(got$restored)
  expect_equal(got$leftovers, character())
})
