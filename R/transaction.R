# Package-scope locking, a write-ahead journal and rollback. A save either
# leaves the previous package state or the complete new one, including after a
# killed R process: the next writer rolls an unfinished transaction back.

lock_dirname <- ".projectData.arrow-lock"
stage_prefix <- ".projectData.arrow-stage-"

acquire_lock <- function(root, timeout = getOption("projectData.arrow.lock_timeout", 30)) {
  lock <- file.path(root, lock_dirname)
  deadline <- Sys.time() + timeout
  repeat {
    if (isTRUE(suppressWarnings(dir.create(lock)))) {
      writeLines(as.character(Sys.getpid()), file.path(lock, "owner"))
      return(lock)
    }
    owner <- suppressWarnings(as.integer(tryCatch(readLines(file.path(lock, "owner"), n = 1L, warn = FALSE),
                                                  error = function(e) NA_character_)))
    if (length(owner) == 1L && !is.na(owner) && !process_alive(owner)) {
      unlink(lock, recursive = TRUE)
      next
    }
    if (Sys.time() > deadline) {
      abort_pdarrow(
        "Another projectData.arrow writer holds the package lock '", lock, "'",
        if (length(owner) == 1L && !is.na(owner)) paste0(" (process ", owner, ")"), ". ",
        "Retry when it finishes; if no other R process is writing to this package, remove that ",
        "directory.", class = "projectData.arrow_lock_error"
      )
    }
    Sys.sleep(0.05)
  }
}

release_lock <- function(lock) unlink(lock, recursive = TRUE)

journal_log <- function(stage, op, a = "", b = "") {
  cat(paste(op, a, b, sep = "\t"), "\n", file = file.path(stage, "journal.tsv"), sep = "", append = TRUE)
}

read_journal <- function(stage) {
  f <- file.path(stage, "journal.tsv")
  if (!file.exists(f)) return(NULL)
  lines <- readLines(f, warn = FALSE)
  parts <- strsplit(lines, "\t", fixed = TRUE)
  lapply(parts, function(p) list(op = p[[1L]], a = p[2L], b = p[3L]))
}

fault_point <- function(label) {
  fault <- getOption("projectData.arrow.fault")
  if (!is.null(fault) && identical(fault$at, label)) {
    if (identical(fault$mode, "exit")) quit(save = "no", status = 7L, runLast = FALSE)
    # Lets a test terminate this process from outside at a known point.
    if (identical(fault$mode, "hang")) {
      file.create(fault$signal)
      Sys.sleep(600)
    }
    abort_pdarrow("Injected fault at '", label, "'.", class = "projectData.arrow_injected_fault")
  }
  invisible()
}

# Undoes the journaled steps in reverse order. Returns TRUE if everything restored.
rollback_journal <- function(stage) {
  steps <- read_journal(stage)
  ok <- TRUE
  manifest_step <- NULL
  replaced <- FALSE
  for (s in rev(steps)) {
    ok <- switch(
      s$op,
      placed = remove_tree(s$a) && ok,
      moved = {
        if (!file.exists(s$a) && !is_symlink(s$a) && file.exists(s$b)) move_path(s$b, s$a) && ok else ok
      },
      madedir = {
        if (dir.exists(s$a) && !is_symlink(s$a) && !length(list.files(s$a, all.files = TRUE, no.. = TRUE))) {
          unlink(s$a, recursive = TRUE)
        }
        ok
      },
      manifest_replace = {
        replaced <- TRUE
        ok
      },
      manifest_backup = {
        manifest_step <- s
        ok
      },
      manifest_none = {
        manifest_step <- s
        ok
      },
      ok
    )
  }
  if (replaced && !is.null(manifest_step)) {
    target <- manifest_step$a
    if (identical(manifest_step$op, "manifest_backup")) {
      tmp <- paste0(target, ".restore")
      ok <- file.copy(manifest_step$b, tmp, overwrite = TRUE) && file.rename(tmp, target) && ok
    } else if (file.exists(target)) {
      ok <- file.remove(target) && ok
    }
    # A manifest directory this transaction created is removed by its madedir step,
    # which runs after this point only if listed earlier; retry for the common case.
    dir <- dirname(target)
    if (dir.exists(dir) && !length(list.files(dir, all.files = TRUE, no.. = TRUE)) &&
        any(vapply(steps, function(s) identical(s$op, "madedir") && identical(s$a, dir), NA))) {
      unlink(dir, recursive = TRUE)
    }
  }
  ok
}

# Finds staging directories left by a writer that died, and resolves them.
recover_interrupted <- function(root) {
  stages <- list.files(root, pattern = paste0("^", gsub(".", "\\.", stage_prefix, fixed = TRUE)),
                       all.files = TRUE, full.names = TRUE)
  recovered <- character()
  for (stage in stages) {
    steps <- read_journal(stage)
    committed <- !is.null(steps) && any(vapply(steps, function(s) identical(s$op, "committed"), NA))
    if (!is.null(steps) && !committed) {
      if (!rollback_journal(stage)) {
        abort_pdarrow(
          "An interrupted projectData.arrow save could not be fully rolled back. The previous files are ",
          "kept under '", file.path(stage, "backup"), "'; restore them by hand and delete the staging directory.",
          class = "projectData.arrow_recovery_error"
        )
      }
      recovered <- c(recovered, basename(stage))
    }
    remove_tree(stage)
  }
  if (length(recovered)) {
    message("projectData.arrow: rolled back an interrupted save; the package is in its previous state.")
  }
  invisible(recovered)
}

# Applies one transaction. `moves` are existing paths to back up before placing
# `place` (a named list of staged -> destination). `plan` is the manifest plan.
commit_transaction <- function(root, stage, manifest, plan, place = list(), old = character()) {
  dir.create(file.path(stage, "backup"), showWarnings = FALSE)
  made <- character()
  ensure_dir <- function(dir) {
    missing <- character()
    while (!dir.exists(dir) && nchar(dir) > nchar(root)) {
      missing <- c(dir, missing)
      dir <- dirname(dir)
    }
    for (d in missing) {
      journal_log(stage, "madedir", d)
      dir.create(d)
    }
  }
  move <- function(from, to) {
    if (!move_path(from, to)) {
      abort_pdarrow("Could not move '", from, "' to '", to, "'.", class = "projectData.arrow_commit_error")
    }
  }
  descriptors_changed <- plan_changes(plan)

  tryCatch({
    for (p in place) ensure_dir(dirname(p$to))
    for (i in seq_along(old)) {
      backup <- file.path(stage, "backup", paste0(i, "_", basename(old[[i]])))
      journal_log(stage, "moved", old[[i]], backup)
      move(old[[i]], backup)
    }
    if (file.exists(manifest)) {
      backup <- file.path(stage, "backup", "manifest.dcf")
      file.copy(manifest, backup, overwrite = TRUE)
      journal_log(stage, "manifest_backup", manifest, backup)
    } else {
      journal_log(stage, "manifest_none", manifest)
    }
    for (p in place) {
      journal_log(stage, "placed", p$to)
      move(p$from, p$to)
    }
    fault_point("after_place")
    if (descriptors_changed) {
      if (length(plan$descriptors)) {
        candidate <- file.path(stage, "manifest.candidate.dcf")
        write_manifest_candidate(plan$descriptors, candidate, root)
        fault_point("after_candidate")
        ensure_dir(dirname(manifest))
        journal_log(stage, "manifest_replace", manifest)
        move(candidate, manifest)
      } else if (file.exists(manifest)) {
        journal_log(stage, "manifest_replace", manifest)
        file.remove(manifest)
        if (!length(list.files(dirname(manifest), all.files = TRUE, no.. = TRUE))) unlink(dirname(manifest), recursive = TRUE)
      }
    }
    fault_point("before_commit")
    journal_log(stage, "committed")
    list(error = NULL, written = descriptors_changed)
  }, error = function(e) {
    list(error = e, restored = rollback_journal(stage))
  })
}
