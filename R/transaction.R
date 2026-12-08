# Package-scope locking, a write-ahead journal and rollback. A save either
# leaves the previous package state or the complete new one, including after a
# killed R process: the next writer rolls an unfinished transaction back.
#
# Locking. The package lock is an operating-system advisory lock (the filelock
# package: fcntl on Unix, LockFileEx on Windows) on one persistent file at the
# package root. The kernel releases it when the holder exits for any reason,
# so there is no stale-owner state to detect and nothing to clean up. The file
# is never deleted or replaced while writers may be waiting, which keeps the
# locked object the same for every contender. The lock is held per process, so
# exclusion is between R processes, not between calls in one process.
#
# Journal (version 2). <stage>/journal.tsv is one tab-separated record per line
# (fields percent-encoded), appended before the operation it describes:
#
#   projectData.arrow-journal  2  <package name>      header, written first
#   manifest  <path>  <md5 of the manifest, or "none"> manifest as it was
#   mkdir     <path>                                   directory about to be created
#   backup    <path>  <backup path>                    existing path about to be moved aside
#   place     <path>                                   staged path about to be moved to <path>
#   committed                                          the transaction is complete
#
# Paths are relative: package paths to the package root, backup paths to the
# staging directory. Recovery never trusts the journal to say how far an
# operation got. An operation can be interrupted before or after it takes effect
# and before or after its completion could be recorded, so every undo step is
# decided from what is on disk and is safe to repeat:
#
#   manifest  restored from its verified backup unless it already matches
#   place     the placed path is removed, unless its backup is gone, which
#             means the old version was already restored and must be kept
#   backup    moved back if the backup still exists; a missing backup with the
#             path present means it was restored (or never moved)
#   mkdir     removed only if empty
#
# A staging directory whose journal was fully undone is marked by renaming the
# journal to journal.done before it is deleted.

lock_name <- ".projectData.arrow-lock"
stage_prefix <- ".projectData.arrow-stage-"
journal_name <- "journal.tsv"
journal_done_name <- "journal.done"
restore_scratch_name <- "manifest.restore.scratch"
removed_manifest_name <- "manifest.removed"
journal_marker <- "projectData.arrow-journal"
journal_version <- 2L
manifest_rel <- "inst/projectData/manifest.dcf"

# ---- locking ------------------------------------------------------------------

lock_error <- function(..., class = NULL) abort_pdarrow(..., class = c(class, "projectData.arrow_lock_error"))

# Roots whose lock this process holds, by canonical path. The operating-system
# lock cannot exclude a second acquisition from the same process (fcntl locks
# belong to the process, and the inner release would drop the outer lock), so
# a call that re-enters through a condition handler is refused here instead.
held_locks <- new.env()

lock_key <- function(root) {
  key <- real_path(root)
  if (.Platform$OS.type == "windows") tolower(key) else key
}

acquire_lock <- function(root, timeout = getOption("projectData.arrow.lock_timeout", 30)) {
  if (!is.numeric(timeout) || length(timeout) != 1L || is.na(timeout) || timeout < 0) {
    lock_error("`options(projectData.arrow.lock_timeout)` must be a non-negative number of seconds.")
  }
  key <- lock_key(root)
  if (exists(key, envir = held_locks, inherits = FALSE)) {
    lock_error(
      "This R process is already writing to the package '", root, "' and holds its lock. ",
      "save_arrow_dataset() and write_arrow_manifest() cannot be called for the same package from inside ",
      "a condition handler (or any code) that runs during one of these writes; the nested call was refused ",
      "before it changed anything.", class = "projectData.arrow_reentrant_lock_error"
    )
  }
  path <- file.path(root, lock_name)
  deadline <- Sys.time() + timeout
  wait_for_legacy_lock(path, deadline, timeout)
  try_lock <- function(ms) {
    tryCatch(
      filelock::lock(path, exclusive = TRUE, timeout = ms),
      error = function(e) {
        lock_error("Could not open the package lock file '", path, "': ", conditionMessage(e),
                   ". Check that the package directory is writable.")
      }
    )
  }
  handle <- try_lock(0)
  if (is.null(handle)) {
    fault_point("lock_waiting")
    remaining <- max(0, as.numeric(deadline - Sys.time(), units = "secs"))
    handle <- try_lock(if (is.finite(remaining)) ceiling(remaining * 1000) else Inf)
  }
  if (is.null(handle)) {
    lock_error(
      "Timed out after ", format(timeout), " seconds waiting for the package lock '", path, "'. ",
      "Another R process is writing to this package. The lock is released by the operating system when ",
      "that process finishes or is killed, so retry in a moment, or wait longer with ",
      "options(projectData.arrow.lock_timeout = <seconds>)."
    )
  }
  assign(key, TRUE, envir = held_locks)
  structure(list(handle = handle, key = key), class = "projectData.arrow_lock")
}

# Version 0.0.0.9001 used a lock *directory* with a process id inside. A
# directory at the lock path cannot be locked, so honour it for as long as its
# recorded owner lives and remove it once the owner is gone. An owner that
# cannot be established (no readable process id) is never assumed dead: it may
# be a writer that has made the directory but not yet recorded itself.
legacy_owner <- function(path) {
  suppressWarnings(as.integer(tryCatch(
    readLines(file.path(path, "owner"), n = 1L, warn = FALSE)[1L], error = function(e) NA_character_
  )))
}

wait_for_legacy_lock <- function(path, deadline, timeout) {
  signalled <- FALSE
  repeat {
    if (!dir.exists(path)) return(invisible())
    owner <- legacy_owner(path)
    known <- length(owner) == 1L && !is.na(owner)
    if (known && !process_alive(owner)) {
      fault_point("legacy_owner_dead")
      remove_legacy_lock(path, deadline, timeout)
      next
    }
    if (!signalled) {
      fault_point("lock_waiting")
      signalled <- TRUE
    }
    if (Sys.time() > deadline) {
      lock_error(
        "Timed out after ", format(timeout), " seconds: '", path, "' is a lock directory left by projectData.arrow ",
        "0.0.0.9001, ",
        if (known) paste0("held by process ", owner, ", which is still running.") else
          paste0("and its owner could not be established (there is no readable process id in '",
                 file.path(path, "owner"), "'), so it is not treated as stale."),
        " If no R process is writing to this package, delete that directory; it is replaced by a lock file."
      )
    }
    Sys.sleep(0.05)
  }
}

# Replaces a dead owner's lock directory with the persistent lock file. Several
# new-version writers can reach this together, and unlinking by path is not
# atomic with the check that the path is still the stale directory: a slow
# contender could delete the lock file another writer had just created and
# locked. A guard lock serializes the removal, and the directory is checked
# again under it, so nobody removes anything once the lock file exists. The
# guard is deleted only after the migration is complete, when no later writer
# can reach this code.
remove_legacy_lock <- function(path, deadline, timeout) {
  guard_path <- paste0(path, ".migrate")
  remaining <- max(0, as.numeric(deadline - Sys.time(), units = "secs"))
  guard <- tryCatch(
    filelock::lock(guard_path, exclusive = TRUE, timeout = ceiling(remaining * 1000)),
    error = function(e) {
      lock_error("Could not open the lock migration file '", guard_path, "': ", conditionMessage(e),
                 ". Check that the package directory is writable.")
    }
  )
  if (is.null(guard)) {
    lock_error("Timed out after ", format(timeout), " seconds waiting to replace the lock directory '", path, "'.")
  }
  on.exit({
    try(filelock::unlock(guard), silent = TRUE)
    try(unlink(guard_path), silent = TRUE)
  })
  if (dir.exists(path)) {
    owner <- legacy_owner(path)
    if (length(owner) == 1L && !is.na(owner) && !process_alive(owner)) {
      unlink(path, recursive = TRUE)
      if (!dir.exists(path)) file.create(path)
    }
  }
  invisible()
}

release_lock <- function(lock) {
  if (!is.null(lock)) {
    rm(list = lock$key, envir = held_locks)
    try(filelock::unlock(lock$handle), silent = TRUE)
  }
  invisible()
}

# ---- fault injection (tests only; inert unless the option is set) ---------------

fault_state <- new.env()

# The option is one spec, or a list of specs, each with: at (one or more labels),
# mode, nth (first hit that fires) and signal (a file). Modes: "error" (default),
# "exit" (die at once), "hang" (signal, then sleep for an outside kill), "signal"
# (signal, continue), "interrupt" (signal, then raise an R interrupt condition, for
# platforms that cannot deliver a real one), "trace" (log label and pid to `signal`, pause `pause`
# seconds, continue) and "fail", which fault_fails() reports instead.
fault_specs <- function(label) {
  fault <- getOption("projectData.arrow.fault")
  if (is.null(fault)) return(list())
  specs <- if (is.null(fault$at)) fault else list(fault)
  Filter(function(f) label %in% f$at, specs)
}

fault_point <- function(label) {
  for (fault in fault_specs(label)) {
    mode <- fault$mode %||% "error"
    if (identical(mode, "fail")) next
    key <- paste(label, mode, sep = "/")
    hits <- (fault_state[[key]] %||% 0L) + 1L
    assign(key, hits, envir = fault_state)
    if (hits < (fault$nth %||% 1L)) next
    switch(
      mode,
      exit = quit(save = "no", status = 7L, runLast = FALSE),
      hang = {
        file.create(fault$signal)
        Sys.sleep(600)
      },
      signal = file.create(fault$signal),
      interrupt = {
        file.create(fault$signal)
        stop(structure(class = c("interrupt", "condition"), list(message = "Injected interrupt", call = NULL)))
      },
      trace = {
        # One binary append per line: cat() writes in pieces, which concurrent
        # writers can interleave into blank or merged lines.
        con <- file(fault$signal, open = "ab")
        writeBin(charToRaw(paste0(label, " ", Sys.getpid(), " \n")), con)
        close(con)
        Sys.sleep(fault$pause %||% 0)
      },
      abort_pdarrow("Injected fault at '", label, "'.", class = "projectData.arrow_injected_fault")
    )
  }
  invisible()
}

fault_fails <- function(label) {
  any(vapply(fault_specs(label), function(f) identical(f$mode, "fail"), NA))
}

# ---- journal writing ------------------------------------------------------------

journal_encode <- function(x) {
  x <- gsub("%", "%25", x, fixed = TRUE)
  x <- gsub("\t", "%09", x, fixed = TRUE)
  x <- gsub("\n", "%0A", x, fixed = TRUE)
  gsub("\r", "%0D", x, fixed = TRUE)
}

journal_decode <- function(x) {
  x <- gsub("%09", "\t", x, fixed = TRUE)
  x <- gsub("%0A", "\n", x, fixed = TRUE)
  x <- gsub("%0D", "\r", x, fixed = TRUE)
  gsub("%25", "%", x, fixed = TRUE)
}

journal_append <- function(stage, ...) {
  fields <- journal_encode(c(...))
  # Binary mode: text mode would turn "\n" into "\r\n" on Windows.
  con <- file(file.path(stage, journal_name), open = "ab")
  on.exit(close(con))
  writeBin(charToRaw(enc2utf8(paste0(paste(fields, collapse = "\t"), "\n"))), con)
}

# `path` relative to `base`; both are absolute, canonical and share a prefix.
rel_path <- function(base, path) {
  prefix <- paste0(sub("/+$", "", base), "/")
  if (!startsWith(path, prefix)) {
    abort_pdarrow("Internal error: '", path, "' is not inside '", base, "'.", class = "projectData.arrow_commit_error")
  }
  substring(path, nchar(prefix) + 1L)
}

# ---- journal reading and validation -----------------------------------------------

journal_ops_v2 <- c(manifest = 2L, mkdir = 1L, backup = 2L, place = 1L, committed = 0L)
journal_ops_v1 <- c(moved = 2L, placed = 1L, madedir = 1L, manifest_backup = 2L, manifest_none = 1L,
                    manifest_replace = 1L, committed = 0L)

# Where an unfinished transaction may write. Everything else is refused.
allowed_destination <- function(rel) grepl("^(data(/.*)?|inst|inst/(extdata|projectData)(/.*)?)$", rel)

# A path that stays exactly where its name says, with no link or junction anywhere on it.
is_confined <- function(base, rel, windows = .Platform$OS.type == "windows") {
  full <- file.path(base, rel)
  expected <- file.path(real_path(base), rel)
  actual <- real_path(full)
  same <- if (windows) tolower(actual) == tolower(expected) else actual == expected
  same && !is_link(full) && is_inside(full, base)
}

# Why a writer must not commit to package-relative `rel`, or NULL. This applies the
# rules recovery applies to a journal entry (a plain, allowed relative path, with no
# link or junction on it and nothing resolving outside the package), so a writer
# never commits to a destination its own journal would later refuse to recover. Each
# existing component is checked, so a missing final name below a linked ancestor and
# a dangling link anywhere on the path are both found. `root` is canonical, which
# makes a package reached through a link to its root acceptable.
destination_problem <- function(root, rel) {
  if (!is_plain_relative(rel) || !allowed_destination(rel)) return("is not a location this package writes to")
  parts <- strsplit(rel, "/", fixed = TRUE)[[1L]]
  for (i in seq_along(parts)) {
    part <- paste(parts[seq_len(i)], collapse = "/")
    full <- file.path(root, part)
    if (is_symlink(full) && !file.exists(full)) {
      return(paste0("is reached through '", part, "', a dangling link"))
    }
    if (is_link(full)) {
      return(paste0("is reached through '", part, "', a symbolic link or junction"))
    }
    if (!file.exists(full)) break
    if (i < length(parts) && !dir.exists(full)) return(paste0("is below '", part, "', which is not a directory"))
  }
  if (!is_confined(root, rel)) return("resolves outside the package")
  NULL
}

# Refuses, before anything is written, if any destination of a transaction fails
# destination_problem(). `rels` are package-relative paths that will be created,
# moved aside, replaced or removed.
check_write_destinations <- function(root, rels) {
  for (rel in unique(rels)) {
    problem <- destination_problem(root, rel)
    if (!is.null(problem)) {
      abort_pdarrow(
        "Refusing to write '", rel, "' in '", root, "': it ", problem, ", so it would not stay inside the ",
        "package source. Nothing was written.", class = "projectData.arrow_unsafe_destination"
      )
    }
  }
  invisible()
}

# Returns list(state = "absent") when there is no journal, list(problem = ) when it
# must not be applied, or list(version, ops, committed). Nothing is modified.
read_journal <- function(root, stage) {
  refuse <- function(...) list(problem = paste0(...))
  if (is_link(stage) || !dir.exists(stage) || !is_inside(stage, root) ||
      !identical(dirname(real_path(stage)), real_path(root)) || !startsWith(basename(stage), stage_prefix)) {
    return(refuse("the staging directory is not a plain directory directly inside this package"))
  }
  file <- file.path(stage, journal_name)
  if (is_link(file)) return(refuse("the journal is a link"))
  if (!file.exists(file)) return(list(state = "absent"))
  bytes <- readBin(file, "raw", file.size(file))
  if (any(bytes == as.raw(0L))) return(refuse("the journal contains binary data"))
  text <- rawToChar(bytes)
  Encoding(text) <- "UTF-8"
  if (!validUTF8(text)) return(refuse("the journal is not valid UTF-8 text"))
  lines <- if (nzchar(text)) strsplit(text, "\n", fixed = TRUE)[[1L]] else character()
  # A final line without its newline was being written when the writer died, so
  # the operation it announced never started.
  if (length(lines) && !endsWith(text, "\n")) lines <- lines[-length(lines)]
  # Fields never hold a raw CR (journal_encode escapes it), so one at a line end is a CRLF ending.
  lines <- sub("\r$", "", lines)
  if (!length(lines)) return(list(version = journal_version, ops = list(), committed = FALSE))

  fields <- lapply(strsplit(lines, "\t", fixed = TRUE), function(p) journal_decode(p))
  if (any(lengths(fields) == 0L)) return(refuse("it contains a blank line"))
  head1 <- fields[[1L]][[1L]]
  if (identical(head1, journal_marker)) return(parse_journal_v2(root, stage, fields, refuse))
  if (head1 %in% names(journal_ops_v1)) return(parse_journal_v1(root, stage, fields, refuse))
  refuse("it does not start with a recognized journal header (first entry '", utils::head(head1, 1L), "')")
}

# Shared by both versions: one validated operation, with absolute paths.
check_op_paths <- function(root, stage, op) {
  bad <- function(...) paste0(...)
  for (what in c("dest", "manifest", "dir")) {
    rel <- op[[what]]
    if (is.null(rel)) next
    if (!is_plain_relative(rel)) return(bad("'", rel, "' is not a plain relative path"))
    if (!allowed_destination(rel)) return(bad("'", rel, "' is not a location this package writes to"))
    if (!is_confined(root, rel)) return(bad("'", rel, "' resolves outside the package or through a link"))
  }
  if (!is.null(op$backup)) {
    if (!is_plain_relative(op$backup) || !startsWith(op$backup, "backup/")) {
      return(bad("backup path '", op$backup, "' is not a plain path under backup/"))
    }
    if (!is_confined(stage, op$backup)) return(bad("backup path '", op$backup, "' resolves outside the staging directory"))
  }
  NULL
}

validate_ops <- function(root, stage, ops, refuse) {
  for (i in seq_along(ops)) {
    problem <- check_op_paths(root, stage, ops[[i]])
    if (!is.null(problem)) return(refuse("entry ", i, " (", ops[[i]]$op, "): ", problem))
  }
  dests <- function(kind) vapply(Filter(function(o) identical(o$op, kind), ops), function(o) o$dest, "")
  for (kind in c("backup", "place")) {
    if (anyDuplicated(dests(kind))) return(refuse("a path is listed twice for '", kind, "'"))
  }
  if (sum(vapply(ops, function(o) identical(o$op, "manifest"), NA)) > 1L) return(refuse("it lists the manifest twice"))
  manifest <- Filter(function(o) identical(o$op, "manifest"), ops)
  if (length(manifest) && !identical(manifest[[1L]]$manifest, manifest_rel)) {
    return(refuse("the manifest entry names '", manifest[[1L]]$manifest, "', not '", manifest_rel, "'"))
  }
  list(version = NA_integer_, ops = ops, committed = any(vapply(ops, function(o) identical(o$op, "committed"), NA)))
}

parse_journal_v2 <- function(root, stage, fields, refuse) {
  header <- c(fields[[1L]], NA_character_, NA_character_)
  if (!identical(header[[2L]], as.character(journal_version))) {
    return(refuse("it was written in journal format '", header[[2L]], "', which this version of ",
                  "projectData.arrow (journal format ", journal_version, ") does not know"))
  }
  package <- header[[3L]]
  desc <- file.path(root, "DESCRIPTION")
  here <- tryCatch(unname(read.dcf(desc, fields = "Package")[1L, 1L]), error = function(e) NA_character_)
  if (is.na(package) || is.na(here) || !identical(package, here)) {
    return(refuse("the journal was written for package '", package, "' but this package is '", here, "'"))
  }
  ops <- list()
  for (i in seq_along(fields)[-1L]) {
    f <- fields[[i]]
    kind <- f[[1L]]
    # strsplit() drops a trailing empty field; none of the version 2 fields may be empty.
    if (!kind %in% names(journal_ops_v2) || length(f) != journal_ops_v2[[kind]] + 1L || any(!nzchar(f))) {
      return(refuse("entry ", i, " is malformed or has an unknown operation ('", kind, "')"))
    }
    ops[[length(ops) + 1L]] <- switch(
      kind,
      manifest = {
        if (!identical(f[[3L]], "none") && !grepl("^[0-9a-f]{32}$", f[[3L]])) {
          return(refuse("entry ", i, " has a malformed manifest checksum"))
        }
        list(op = kind, manifest = f[[2L]], original = f[[3L]], backup = "backup/manifest.dcf")
      },
      mkdir = list(op = kind, dir = f[[2L]]),
      backup = list(op = kind, dest = f[[2L]], backup = f[[3L]]),
      place = list(op = kind, dest = f[[2L]]),
      committed = list(op = kind)
    )
  }
  out <- validate_ops(root, stage, ops, refuse)
  if (is.null(out$problem)) out$version <- journal_version
  out
}

# Version 0.0.0.9001 wrote absolute paths. They are accepted only when every
# one lies inside this package (and the backups inside this staging directory),
# which is not so for a copied or moved package.
parse_journal_v1 <- function(root, stage, fields, refuse) {
  root_prefix <- paste0(sub("/+$", "", root), "/")
  stage_prefix_abs <- paste0(sub("/+$", "", stage), "/")
  to_rel <- function(path, prefix, what, i) {
    if (is.na(path) || !startsWith(path, prefix)) {
      stop(structure(class = c("pdarrow_journal_problem", "error", "condition"), list(
        message = paste0("entry ", i, " refers to ", what, " '", path, "', outside ",
                         if (identical(prefix, root_prefix)) "this package" else "this staging directory",
                         " ('", sub("/$", "", prefix), "'). The journal was written by projectData.arrow ",
                         "0.0.0.9001 with absolute paths, and the package was probably copied or moved"),
        call = NULL)))
    }
    substring(path, nchar(prefix) + 1L)
  }
  ops <- list()
  replaced <- FALSE
  problem <- tryCatch({
    for (i in seq_along(fields)) {
      f <- fields[[i]]
      f <- c(f, rep(NA_character_, 3L - length(f)))
      kind <- f[[1L]]
      if (!kind %in% names(journal_ops_v1)) return(refuse("entry ", i, " has an unknown operation ('", kind, "')"))
      ops[[length(ops) + 1L]] <- switch(
        kind,
        moved = list(op = "backup", dest = to_rel(f[[2L]], root_prefix, "a file", i),
                     backup = to_rel(f[[3L]], stage_prefix_abs, "a backup", i)),
        placed = list(op = "place", dest = to_rel(f[[2L]], root_prefix, "a file", i)),
        madedir = list(op = "mkdir", dir = to_rel(f[[2L]], root_prefix, "a directory", i)),
        manifest_backup = list(op = "manifest", manifest = to_rel(f[[2L]], root_prefix, "the manifest", i),
                               original = NA_character_, backup = to_rel(f[[3L]], stage_prefix_abs, "a backup", i),
                               legacy = TRUE),
        manifest_none = list(op = "manifest", manifest = to_rel(f[[2L]], root_prefix, "the manifest", i),
                             original = "none", backup = NULL, legacy = TRUE),
        manifest_replace = {
          replaced <- TRUE
          NULL
        },
        committed = list(op = "committed")
      )
    }
    NULL
  }, pdarrow_journal_problem = function(e) conditionMessage(e))
  if (!is.null(problem)) return(refuse(problem))
  ops <- Filter(Negate(is.null), ops)
  for (i in seq_along(ops)) if (identical(ops[[i]]$op, "manifest")) ops[[i]]$replaced <- replaced
  out <- validate_ops(root, stage, ops, refuse)
  if (is.null(out$problem)) out$version <- 1L
  out
}

# ---- rollback ------------------------------------------------------------------------

file_md5 <- function(path) if (file.exists(path)) unname(tools::md5sum(path)) else NA_character_

# Brings the manifest back to what the journal says it was. Returns a problem
# string or NULL. Safe to repeat.
restore_manifest <- function(root, stage, op) {
  target <- file.path(root, op$manifest)
  backup <- if (!is.null(op$backup)) file.path(stage, op$backup)
  if (isTRUE(op$legacy) && !isTRUE(op$replaced)) return(NULL)
  if (identical(op$original, "none")) {
    if (file.exists(target) && !isTRUE(file.remove(target))) return("could not remove the manifest this save created")
    return(NULL)
  }
  have <- file_md5(target)
  if (!is.na(op$original)) {
    if (identical(have, op$original)) return(NULL)
    if (is.null(backup) || !identical(file_md5(backup), op$original)) {
      return("the manifest differs from its original, and its backup is missing or does not match its recorded checksum")
    }
  } else {
    # Version 1 recorded no checksum: accept a backup only if it is a usable manifest.
    usable <- !is.null(backup) && file.exists(backup) &&
      !inherits(try(read_existing_manifest(backup), silent = TRUE), "try-error")
    if (!usable) return("the manifest backup is missing or is not a readable manifest")
    if (identical(have, file_md5(backup))) return(NULL)
  }
  dir.create(dirname(target), recursive = TRUE, showWarnings = FALSE)
  # The scratch copy lives at a fixed name inside this transaction's private
  # stage, so a later process knows it owns the file whatever state a killed
  # attempt left (nothing, a partial copy or a verified copy) and nothing is
  # ever named by a pattern in the package's own directories. The stage is a
  # directory of the package root, the same tree as the manifest, so the final
  # rename is an in-place replacement; a rename that cannot be made (for
  # example across a mount point) is reported and leaves the backup untouched.
  tmp <- file.path(stage, restore_scratch_name)
  unlink(tmp)
  if (file.exists(tmp) || is_symlink(tmp)) return("could not clear an earlier scratch copy of the manifest")
  finished <- FALSE
  on.exit(if (!finished) unlink(tmp), add = TRUE)
  copied <- !fault_fails("manifest_restore_copy") &&
    isTRUE(file.copy(backup, tmp, overwrite = FALSE)) && identical(file_md5(tmp), file_md5(backup))
  if (copied) fault_point("before_restore_rename")
  if (!copied) return("could not copy the manifest backup back")
  if (fault_fails("manifest_restore_rename") || !isTRUE(file.rename(tmp, target))) {
    # Only a verified backup of a manifest that is now absent can be restored by hand.
    if (!is.na(op$original) && !file.exists(target) && !is_symlink(target)) {
      return(paste0("the manifest is missing. Copy the verified backup '", backup, "' to '", target,
                    "', keep the staging directory, and rerun write_arrow_manifest() on the package. ",
                    "The writer will verify the restored manifest and finish recovery"))
    }
    return("could not rename the verified manifest copy into place")
  }
  finished <- TRUE
  fault_point("after_restore_manifest")
  NULL
}

# Undoes a transaction from the state on disk. Validates the whole journal
# first and changes nothing if it is not acceptable. Returns list(ok, refused,
# problems); `refused` means that nothing was touched.
rollback_transaction <- function(root, stage) {
  j <- read_journal(root, stage)
  if (!is.null(j$problem)) return(list(ok = FALSE, refused = TRUE, problems = j$problem))
  if (identical(j$state, "absent")) {
    held <- length(list.files(file.path(stage, "backup"), all.files = TRUE, no.. = TRUE, recursive = TRUE))
    if (held) {
      return(list(ok = FALSE, refused = TRUE,
                  problems = "backup files exist but the journal that describes them is missing"))
    }
    return(list(ok = TRUE, refused = FALSE, problems = character()))
  }
  ops <- j$ops
  of <- function(kind) Filter(function(o) identical(o$op, kind), ops)
  problems <- character()
  fail <- function(...) problems <<- c(problems, paste0(...))

  for (op in of("manifest")) {
    p <- restore_manifest(root, stage, op)
    if (!is.null(p)) fail(p)
  }

  backups <- of("backup")
  by_dest <- stats::setNames(backups, vapply(backups, function(o) o$dest, ""))
  gone <- function(path) !file.exists(path) && !is_symlink(path)
  for (op in rev(of("place"))) {
    dest <- file.path(root, op$dest)
    b <- by_dest[[op$dest]]
    # The old version was already put back; what stands at `dest` is that version.
    if (!is.null(b) && gone(file.path(stage, b$backup))) next
    if (!gone(dest) && !remove_tree(dest)) fail("could not remove the new '", op$dest, "'")
  }

  for (op in rev(backups)) {
    dest <- file.path(root, op$dest)
    backup <- file.path(stage, op$backup)
    if (gone(backup)) {
      if (gone(dest)) fail("'", op$dest, "' is in neither its place nor its backup")
      next
    }
    if (!gone(dest)) {
      fail("'", op$dest, "' cannot be restored because something else is in its place")
    } else if (!move_path(backup, dest)) {
      fail("could not move the backup back to '", op$dest, "'")
    } else {
      fault_point("after_restore")
    }
  }

  for (op in rev(of("mkdir"))) {
    dir <- file.path(root, op$dir)
    if (dir.exists(dir) && !is_symlink(dir) && !length(list.files(dir, all.files = TRUE, no.. = TRUE))) {
      unlink(dir, recursive = TRUE)
    }
  }
  list(ok = !length(problems), refused = FALSE, problems = problems)
}

# Finds staging directories left by writers that died, and resolves them. A
# journal that cannot be proven to belong to this package, or whose undo cannot
# be completed, stops the writer and leaves everything as it is.
recover_interrupted <- function(root) {
  fault_point("recovery_start")
  stages <- list.files(root, pattern = paste0("^", gsub(".", "\\.", stage_prefix, fixed = TRUE)),
                       all.files = TRUE, full.names = TRUE)
  recovered <- character()
  failures <- character()
  for (stage in stages) {
    name <- basename(stage)
    if (file.exists(file.path(stage, journal_done_name)) && !is_link(stage)) {
      remove_tree(stage)
      next
    }
    j <- read_journal(root, stage)
    if (!is.null(j$problem)) {
      failures <- c(failures, paste0("  ", name, ": not applied, nothing was changed (", j$problem, ")"))
      next
    }
    if (isTRUE(j$committed)) {
      remove_tree(stage)
      next
    }
    result <- rollback_transaction(root, stage)
    if (!result$ok) {
      failures <- c(failures, paste0(
        "  ", name, if (result$refused) ": not applied, nothing was changed (" else ": only partly undone (",
        paste(result$problems, collapse = "; "), ")"
      ))
      next
    }
    file.rename(file.path(stage, journal_name), file.path(stage, journal_done_name))
    remove_tree(stage)
    recovered <- c(recovered, name)
  }
  if (length(failures)) {
    abort_pdarrow(
      "An interrupted projectData.arrow save in '", root, "' could not be recovered. The journal and ",
      "remaining backups are in the named staging directory:\n", paste(failures, collapse = "\n"), "\n",
      "If this package was copied or moved while a save was unfinished, run a writer from the original ",
      "location so it can recover. Keep the staging directory while resolving the reported problem, ",
      "then rerun the writer so it can finish recovery.",
      class = "projectData.arrow_recovery_error"
    )
  }
  if (length(recovered)) {
    message("projectData.arrow: rolled back an interrupted save; the package is in its previous state.")
  }
  invisible(recovered)
}

# ---- applying a transaction ------------------------------------------------------------

# Applies one transaction. `old` are existing paths to move aside before the
# staged `place` entries (each list(from, to)) are moved into position. `plan`
# is the manifest plan.
commit_transaction <- function(root, stage, manifest, plan, place = list(), old = character()) {
  fail <- function(...) abort_pdarrow(..., class = "projectData.arrow_commit_error")
  log <- function(...) journal_append(stage, ...)
  ensure_dir <- function(dir) {
    missing <- character()
    while (!dir.exists(dir) && nchar(dir) > nchar(root)) {
      missing <- c(dir, missing)
      dir <- dirname(dir)
    }
    for (d in missing) {
      log("mkdir", rel_path(root, d))
      if (!isTRUE(dir.create(d))) fail("Could not create the directory '", d, "'.")
    }
  }
  move <- function(from, to) {
    if (!move_path(from, to)) fail("Could not move '", from, "' to '", to, "'.")
  }
  descriptors_changed <- plan_changes(plan)

  tryCatch({
    package <- unname(read.dcf(file.path(root, "DESCRIPTION"), fields = "Package")[1L, 1L])
    log(journal_marker, journal_version, package)
    dir.create(file.path(stage, "backup"), showWarnings = FALSE)

    # The manifest is backed up and the backup verified before anything else changes.
    original <- if (file.exists(manifest)) file_md5(manifest) else "none"
    log("manifest", rel_path(root, manifest), original)
    if (!identical(original, "none")) {
      backup <- file.path(stage, "backup", "manifest.dcf")
      partial <- paste0(backup, ".partial")
      copied <- !fault_fails("manifest_backup") && isTRUE(file.copy(manifest, partial, overwrite = TRUE)) &&
        identical(file_md5(partial), original) && isTRUE(file.rename(partial, backup))
      if (!copied) {
        fail("Could not make a verified backup of '", manifest, "'; the manifest and package were not changed.")
      }
    }

    for (p in place) ensure_dir(dirname(p$to))
    for (i in seq_along(old)) {
      backup <- file.path(stage, "backup", paste0(i, "_", basename(old[[i]])))
      log("backup", rel_path(root, old[[i]]), rel_path(stage, backup))
      move(old[[i]], backup)
    }
    for (p in place) {
      log("place", rel_path(root, p$to))
      move(p$from, p$to)
    }
    fault_point("after_place")
    if (descriptors_changed) {
      if (length(plan$descriptors)) {
        candidate <- file.path(stage, "manifest.candidate.dcf")
        write_manifest_candidate(plan$descriptors, candidate, root, tolerate = plan$damaged,
                                 existing = manifest)
        fault_point("after_candidate")
        ensure_dir(dirname(manifest))
        move(candidate, manifest)
      } else if (file.exists(manifest)) {
        # The manifest is renamed into the private stage, not deleted. A deleted
        # file can only come back by copying its backup in, and that final rename
        # fails when inst/projectData is on another filesystem than the stage, which
        # would leave the manifest absent and every later writer failing the same
        # way. A rename that cannot be made fails here, while the manifest is still
        # in place, and the transaction rolls back with nothing lost. On one
        # filesystem it is atomic, so recovery can always rename a copy back.
        aside <- file.path(stage, removed_manifest_name)
        if (file.exists(aside) || is_symlink(aside) || fault_fails("manifest_move_aside") ||
            !move_path(manifest, aside)) {
          fail("Could not remove '", manifest, "' recoverably: it could not be moved into the private staging ",
               "directory '", stage, "'. Removing the last record needs inst/projectData to be on the same ",
               "filesystem as the package root, so a mount point or separate volume at inst/projectData prevents it. ",
               "The manifest and package were not changed.")
        }
        if (!length(list.files(dirname(manifest), all.files = TRUE, no.. = TRUE))) {
          unlink(dirname(manifest), recursive = TRUE)
        }
      }
    }
    fault_point("before_commit")
    log("committed")
    list(error = NULL, written = descriptors_changed)
  }, error = function(e) {
    result <- rollback_transaction(root, stage)
    list(error = e, restored = result$ok)
  })
}
