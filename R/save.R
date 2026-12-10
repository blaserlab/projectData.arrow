#' Save tabular data into a data package as an Arrow resource
#'
#' Authors an Arrow resource inside a data package *source* directory. The
#' resource is stored under `inst/extdata/<name>.pdarrow/`, a small placeholder
#' with the public object name is written to `data/<name>.rda`, and the
#' package's `inst/projectData/manifest.dcf` is reconciled, all in one
#' transaction. The contract (a native Arrow Dataset or Table) is chosen here,
#' once, and honored on every later lookup.
#'
#' @section Input:
#' `x` is either a path or an object.
#'
#' * A path to a file or to a homogeneous directory. The files are copied and
#'   the directory structure is preserved. The format is inferred only when
#'   unambiguous (magic bytes for Parquet, Feather version 1, IPC files and
#'   IPC streams; the file extension for `.csv`, `.tsv` and newline-delimited
#'   JSON, optionally with a `.gz`, `.bz2`, `.zst` or `.lz4` suffix) and is
#'   always verified. Otherwise pass `format`.
#' * A data.frame, Arrow Table, RecordBatch or Dataset. A new Parquet resource
#'   is written (or an IPC file with `format = "ipc"`). Datasets are streamed
#'   through Arrow's dataset writer. Other writer/format pairs are rejected;
#'   write the file yourself and pass its path.
#'
#' @section Formats and access:
#' | Stored format | `format` | Returned with `access = "auto"` |
#' |---|---|---|
#' | Parquet file or directory | `"parquet"` | Dataset |
#' | IPC file / Feather version 2 | `"ipc"` | Dataset |
#' | CSV, TSV, delimited text | `"csv"`, `"tsv"`, `"delimited"` | Dataset (explicit schema and parser settings) |
#' | Newline-delimited JSON | `"ndjson"` | Dataset (top-level arrays are rejected) |
#' | Feather version 1 | `"feather1"` | Table (single file) |
#' | IPC stream | `"ipc_stream"` | Table (single file) |
#'
#' `"feather"` accepts either Feather version and resolves it from the file
#' contents. `access = "dataset"` fails, before anything is written, for the
#' table-only encodings. `access = "table"` materializes any supported resource
#' as an Arrow Table at first access. An Arrow Table is never silently
#' collected to a data.frame, and a Dataset is never silently turned into a
#' Table.
#'
#' @section Partitioning:
#' For a path, `partitioning = NULL` means no partition interpretation. Use
#' `"hive"` to read `key=value` directories (types are inferred from the
#' values and stored), `list(hive = c(charge = "int32"))` to declare types, or
#' a character vector of ordered field names for directory partitioning
#' (`c("source", "charge")`, or named with types, `c(charge = "int32")`).
#' Partition keys must be absent from the data files. For an object,
#' `partitioning` names the columns to partition the new output by, which are
#' written as Hive directories; `"hive"` is rejected for objects because
#' nothing is repartitioned silently. Portable partition types are the integer
#' and floating point types, string, boolean and date32.
#'
#' @section Parser options:
#' `parse_options` accepts only documented, serializable settings, and errors
#' on anything else: for delimited text `delimiter` (one character), `quote`
#' (one character, or `NA` for no quoting), `header` (`TRUE`/`FALSE`) and
#' `skip_rows`. Newline-delimited JSON, Parquet and IPC have none. Empty
#' strings and `"NA"` read as null. A schema for delimited text should be
#' declared with `schema`; otherwise it is inferred from the start of each
#' file at authoring time, checked across fragments and then stored.
#'
#' With `header = TRUE`, the header row of every file is checked at authoring
#' (using the delimiter, quote and `skip_rows` you gave) and must list exactly
#' the physical columns of the schema, in the same order. Partition fields
#' that come from directory names are not columns of the files and are not
#' expected in the header. A mismatch in any file, not only the first, aborts
#' the save before anything is written. With `header = FALSE` there is nothing
#' to compare; to ignore a header row you do not want to match, skip it with
#' `skip_rows` and set `header = FALSE`. This check covers structure only.
#' Values are validated against the declared types only in the first rows
#' (the first parser block) of each file, to keep authoring bounded. A value
#' that cannot be converted, further into a file, is therefore not found at
#' authoring or when the Dataset is retrieved (which stays lazy). It surfaces
#' as an Arrow conversion error at the first query that scans that value,
#' possibly long after the package was built; column projection and partition
#' pruning can avoid it. Declare `string` for a column you cannot vouch for, or
#' validate the files first.
#'
#' @section Safety:
#' Saves are staged and verified before any file in the package is touched. A
#' failed or interrupted save is rolled back, immediately or by the next writer.
#' Only a resource this package can demonstrably show it wrote is ever
#' replaced, and then only with `overwrite = TRUE`. Foreign placeholders,
#' conflicting manifest owners, malformed manifests and manifest records of
#' this adapter whose resource files are missing abort the save before
#' anything is written (see [write_arrow_manifest()] for the last).
#'
#' Concurrent writers, in this and in other R processes, are serialized by an
#' operating-system file lock on `.projectData.arrow-lock` at the package root,
#' taken before any recovery and held until the transaction is cleaned up. The
#' system releases the lock when its holder exits, however it exits, so a
#' killed writer never leaves a stale lock; a writer waits up to
#' `getOption("projectData.arrow.lock_timeout", 30)` seconds and then fails
#' naming the lock file. The lock file is persistent and empty: leave it in
#' place. Staging directories, which hold the write-ahead journal and the
#' backups of an unfinished save, are named `.projectData.arrow-stage-*`. A
#' later writer undoes an unfinished save from its journal before doing
#' anything else. Journals store paths relative to the package, so a copied
#' package recovers itself and never touches the original; a journal that
#' cannot be shown to belong to the package it is found in (for example one
#' written by version 0.0.0.9001 with absolute paths, in a package that was
#' copied or moved) is left untouched, and the writer stops with instructions.
#' Add `^\\.projectData\\.arrow-` to `.Rbuildignore` and
#' `.projectData.arrow-*` to `.gitignore`.
#'
#' @param x A path to a file or directory, or a data.frame, Arrow Table,
#'   RecordBatch or Dataset.
#' @param name The public object name: a syntactically valid R name that does
#'   not start with a dot.
#' @param package_dir The data package source directory.
#' @param format `NULL` to infer, or one of `"parquet"`, `"ipc"`, `"feather"`,
#'   `"feather1"`, `"ipc_stream"`, `"csv"`, `"tsv"`, `"delimited"`, `"ndjson"`.
#' @param access `"auto"`, `"dataset"` or `"table"`.
#' @param schema Optional Arrow [arrow::schema()] for the whole dataset,
#'   partition fields included, for file inputs.
#' @param partitioning See the Partitioning section.
#' @param parse_options A named list of parser settings; see above.
#' @param overwrite Replace an existing resource of this name that this
#'   package demonstrably owns.
#'
#' @return Invisibly, a list with `name`, `package`, `directory`,
#'   `placeholder`, `manifest`, `manifest_status`, `replaced`,
#'   `removed_stale` (always empty: a save never removes records, see
#'   [write_arrow_manifest()]), `format` and `access`.
#'
#' @seealso [write_arrow_manifest()], [projectData_loaders()]
#' @examples
#' pkg <- file.path(tempdir(), "exampleData")
#' dir.create(file.path(pkg, "R"), recursive = TRUE)
#' writeLines(c("Package: exampleData", "Version: 0.0.1"), file.path(pkg, "DESCRIPTION"))
#' save_arrow_dataset(
#'   data.frame(charge = c(2L, 2L, 3L), peptide = c("AK", "BK", "CK")),
#'   "psms", package_dir = pkg, partitioning = "charge"
#' )
#' list.files(file.path(pkg, "inst"), recursive = TRUE)
#' unlink(pkg, recursive = TRUE)
#' @export
save_arrow_dataset <- function(x, name, package_dir = ".", format = NULL, access = "auto",
                               schema = NULL, partitioning = NULL, parse_options = list(),
                               overwrite = FALSE) {
  call <- sys.call()
  if (!is_string(name) || !identical(make.names(name), name) || startsWith(name, ".")) {
    save_error("`name` must be a single syntactically valid R object name that does not start with a dot.")
  }
  if (!is_flag(overwrite)) save_error("`overwrite` must be TRUE or FALSE.")

  # Everything that can be refused is refused before the first write.
  plan <- plan_save(x, format, access, schema, partitioning, parse_options)
  root <- check_package_source(package_dir, call = call)
  package <- unname(read.dcf(file.path(root, "DESCRIPTION"), fields = "Package")[1L, 1L])

  lock <- acquire_lock(root)
  stage <- NULL
  # Until a commit is known to have finished or been undone, the stage may hold
  # the only copy of what the commit moved; an interrupt must not delete it.
  keep_stage <- FALSE
  on.exit({
    if (!is.null(stage) && !keep_stage) remove_tree(stage)
    release_lock(lock)
  }, add = TRUE)
  recover_interrupted(root)

  # Before anything is read through, moved or written: every final destination.
  check_write_destinations(root, c(
    paste0("inst/extdata/", resource_dir_name(name)), paste0("data/", name, ".rda"), manifest_rel
  ))
  manifest <- manifest_path(root)
  existing <- read_existing_manifest(manifest)
  dest <- file.path(root, "inst", "extdata", resource_dir_name(name))
  if (identical(plan$kind, "files") && any(is_inside(plan$inp$files, dest))) {
    save_error("The input lies inside the resource being written ('", dest, "'); copy it elsewhere first.")
  }
  target <- check_save_targets(root, name, existing)
  check_write_destinations(root, vapply(c(target$resource, target$placeholders), rel_path, "", base = root,
                                        USE.NAMES = FALSE))

  # Judge the manifest against what is on disk before the proposed resource is
  # substituted into the plan; otherwise a stale record for `name` itself would
  # look repaired by the very save that has not happened yet. This follows the
  # ownership and destination refusals (absence is not ownership) and precedes
  # the exists refusal, which only a healthy record may reach.
  found <- discover_owned_resources(root)
  refuse_stale(plan_manifest(existing, found, root), root)
  refuse_existing(name, target, overwrite)
  found <- rbind(
    found[found$resource != name, , drop = FALSE],
    data.frame(resource = name, status = "discovered", reason = NA_character_, access = plan$access,
               stringsAsFactors = FALSE)
  )
  manifest_plan <- plan_manifest(existing, found, root)
  own <- manifest_plan$report[manifest_plan$report$resource == name & manifest_plan$report$status == "conflict", ]
  if (nrow(own)) {
    save_error("Cannot register '", name, "' in the manifest: ", own$detail, ". Nothing was written.",
               class = "projectData.arrow_conflict")
  }

  stage <- tempfile(stage_prefix, tmpdir = root)
  if (!isTRUE(suppressWarnings(dir.create(stage))) || is_symlink(stage)) {
    save_error("Could not create a staging directory under '", root, "'; nothing was written. ",
               "Check that the package directory is writable.")
  }
  staged <- build_resource(plan, name, stage)
  dir.create(file.path(stage, "data"))
  staged_placeholder <- file.path(stage, "data", paste0(name, ".rda"))
  write_placeholder(staged_placeholder, name, package)
  if (!is_our_placeholder(staged_placeholder, name)) {
    save_error("Internal error: the generated placeholder is not recognized; nothing was written.")
  }

  keep_stage <- TRUE
  outcome <- commit_transaction(
    root, stage, manifest, manifest_plan,
    place = list(list(from = staged, to = dest),
                 list(from = staged_placeholder, to = file.path(root, "data", paste0(name, ".rda")))),
    old = c(target$resource, target$placeholders)
  )
  keep_stage <- !is.null(outcome$error) && !isTRUE(outcome$restored)
  if (!is.null(outcome$error)) {
    save_error(
      "Saving '", name, "' failed while writing to the package: ", conditionMessage(outcome$error), "\n",
      if (outcome$restored) "The previous files were restored." else
        paste0("Restoring the previous files also failed; they are kept in '", file.path(stage, "backup"), "'."),
      class = if (inherits(outcome$error, "projectData.arrow_manifest_error")) "projectData.arrow_manifest_error"
    )
  }
  report_manifest_changes(manifest_plan, outcome$written, warn = FALSE, except = name)
  status <- manifest_plan$report$status[manifest_plan$report$resource == name &
                                          manifest_plan$report$status %in% c("added", "updated", "unchanged")]
  report_save(root, name, status, target$replaced)
  invisible(list(
    name = name, package = package, directory = dest,
    placeholder = file.path(root, "data", paste0(name, ".rda")), manifest = manifest,
    manifest_status = status, replaced = target$replaced,
    removed_stale = character(),
    format = plan$format, access = plan$access
  ))
}

#' Reconcile the manifest with the Arrow resources in a data package
#'
#' Scans `inst/extdata/*.pdarrow` for valid, marked resources that have a
#' recognized placeholder in `data/`, and brings this adapter's records in
#' `inst/projectData/manifest.dcf` into agreement. Records belonging to other
#' adapters or written by hand, and descriptive fields such as `Title`, are
#' preserved. A record of this adapter with no `HelpTopic` gets the object name
#' as its topic, even if no Rd page exists yet; the data package must supply
#' the matching `\alias{<name>}` (roxygen2 generates it for a documented object). An
#' explicit nonempty `HelpTopic` is kept. To repair a data package built with an
#' older version, run this function in its source tree and reinstall.
#' The function is idempotent: a second run leaves the manifest
#' byte-for-byte unchanged.
#'
#' A record of this adapter whose resource directory or placeholder is missing
#' is *stale*. Stale records are never dropped implicitly: the call (and
#' [save_arrow_dataset()], for any resource in the same package) stops with an
#' error of class `projectData.arrow_stale_manifest` before anything is
#' written, naming each resource, the path that is missing and the remedies.
#' The manifest is left byte for byte as it was. A record can be missing
#' files because a checkout is incomplete, so restoring the files is usually
#' the right fix. Pass `prune_stale = TRUE` to delete the records on purpose.
#' A missing record for a valid, marked resource that has its placeholder is
#' still added automatically.
#'
#' Resources that cannot be registered, and conflicts with entries owned by
#' someone else, are reported with warnings and left alone. A malformed
#' manifest aborts the call before anything is written.
#'
#' @param package_dir The data package source directory.
#' @param prune_stale If `TRUE`, delete stale records of this adapter. Only a
#'   record that names one of this adapter's loaders and points at its own
#'   `extdata/<resource>.pdarrow` directory is eligible, and only when that
#'   directory or `data/<resource>.rda` is missing. Records of other adapters,
#'   hand-written records for other loaders, and records of resources that
#'   exist but fail validation are never removed. Removed records are listed in
#'   the result and in a message. Resource files are never deleted, and
#'   the other records, with their hand-written fields, are kept.
#'
#' @return Invisibly, a data frame with one row per resource and the columns
#'   `resource`, `status` (`"added"`, `"updated"`, `"unchanged"`, `"removed"`,
#'   `"skipped"` or `"conflict"`) and `detail`, with attributes `manifest`
#'   (the manifest path) and `written` (whether the file changed). `"removed"`
#'   occurs only with `prune_stale = TRUE`.
#'
#' @seealso [save_arrow_dataset()]
#' @examples
#' pkg <- file.path(tempdir(), "manifestExample")
#' dir.create(pkg)
#' writeLines(c("Package: manifestExample", "Version: 0.0.1"), file.path(pkg, "DESCRIPTION"))
#' save_arrow_dataset(data.frame(x = 1:3), "tbl", package_dir = pkg)
#' write_arrow_manifest(package_dir = pkg)
#' unlink(pkg, recursive = TRUE)
#' @export
write_arrow_manifest <- function(package_dir = ".", prune_stale = FALSE) {
  if (!is_flag(prune_stale)) save_error("`prune_stale` must be TRUE or FALSE.")
  root <- check_package_source(package_dir, call = sys.call())
  manifest <- manifest_path(root)
  lock <- acquire_lock(root)
  stage <- NULL
  # Until a commit is known to have finished or been undone, the stage may hold
  # the only copy of what the commit moved; an interrupt must not delete it.
  keep_stage <- FALSE
  on.exit({
    if (!is.null(stage) && !keep_stage) remove_tree(stage)
    release_lock(lock)
  }, add = TRUE)
  recover_interrupted(root)

  existing <- read_existing_manifest(manifest)
  plan <- plan_manifest(existing, discover_owned_resources(root), root, prune_stale = prune_stale)
  if (!prune_stale) refuse_stale(plan, root)
  written <- FALSE
  if (plan_changes(plan)) {
    check_write_destinations(root, manifest_rel)
    stage <- tempfile(stage_prefix, tmpdir = root)
    dir.create(stage)
    keep_stage <- TRUE
    outcome <- commit_transaction(root, stage, manifest, plan)
    keep_stage <- !is.null(outcome$error) && !isTRUE(outcome$restored)
    if (!is.null(outcome$error)) {
      manifest_error(conditionMessage(outcome$error))
    }
    written <- outcome$written
  }
  report_manifest_changes(plan, written)
  invisible(structure(plan$report, manifest = manifest, written = written))
}

# ---- save helpers -------------------------------------------------------------

# Establishes what may be replaced and refuses what is foreign or unowned.
# Whether an owned resource may be replaced is decided by `refuse_existing()`.
check_save_targets <- function(root, name, existing) {
  dest <- file.path(root, "inst", "extdata", resource_dir_name(name))
  candidates <- data_candidates(root, name)
  placeholders <- character()
  if (length(candidates)) {
    status <- placeholder_status(root, name)
    if (!identical(status$status, "discovered")) {
      abort_pdarrow(
        "Cannot write '", name, "': ", status$reason, ". This package never replaces a data file it did ",
        "not write. Choose another `name`, or move that file yourself. Nothing was written.",
        class = c("projectData.arrow_conflict", "projectData.arrow_foreign_placeholder")
      )
    }
    placeholders <- file.path(root, "data", candidates)
  }
  mine <- Filter(function(d) identical(d$resource, name), existing)
  record <- if (length(mine)) mine[[1L]]
  if (!is.null(record) && !record$loader %in% loader_ids) {
    abort_pdarrow("Cannot write '", name, "': the manifest assigns it to loader '", record$loader,
                  "'. Nothing was written.", class = "projectData.arrow_conflict")
  }
  exists <- file.exists(dest) || is_symlink(dest)
  if (!exists) {
    return(list(resource = character(), placeholders = placeholders, replaced = FALSE))
  }
  verdict <- resource_ownership(dest, name, record, length(placeholders) > 0L)
  if (!isTRUE(verdict$owned)) {
    abort_pdarrow(
      "'inst/extdata/", resource_dir_name(name), "' exists but this package cannot show that it wrote it (",
      verdict$reason, "), so it will not be replaced, with or without `overwrite`. Nothing was written. ",
      "Choose another `name`, or move or delete that directory yourself.",
      class = "projectData.arrow_not_owned"
    )
  }
  list(resource = dest, placeholders = placeholders, replaced = TRUE)
}

# An owned resource of this name is present. Raised only after the stale-record
# check, so a record with missing files is reported as stale, not as existing.
refuse_existing <- function(name, target, overwrite) {
  if (target$replaced && !overwrite) {
    abort_pdarrow("Resource '", name, "' already exists; use `overwrite = TRUE` to replace it. Nothing was written.",
                  class = "projectData.arrow_exists")
  }
  invisible()
}

# At least two independent pieces of evidence that this package wrote `dest`.
resource_ownership <- function(dest, name, record, has_placeholder) {
  refuse <- function(reason) list(owned = FALSE, reason = reason)
  if (is_link(dest)) return(refuse("it is a symbolic link"))
  if (!dir.exists(dest)) return(refuse("it is not a directory"))
  tree <- list_tree(dest)
  odd <- tree[tree$kind %in% c("symlink", "other"), "path"]
  if (length(odd)) return(refuse(paste0("it contains links or special files: ", paste(utils::head(odd, 3L), collapse = ", "))))
  stray <- setdiff(unique(sub("/.*$", "", tree$path)), c(metadata_file, schema_file, inventory_file, payload_dir))
  if (length(stray)) return(refuse(paste0("it contains entries this package never writes: ", paste(stray, collapse = ", "))))
  marker <- is.null(read_resource(dest)$problem) && identical(read_resource(dest)$meta$name, name)
  agrees <- !is.null(record) && identical(record$source, paste0("extdata/", resource_dir_name(name))) &&
    identical(record$objects, name)
  evidence <- c(`a valid marker` = marker, `a manifest entry of this adapter` = agrees,
                `a recognized placeholder` = isTRUE(has_placeholder))
  if (sum(evidence) < 2L) {
    return(refuse(paste0("ownership needs two of a valid marker, a manifest entry of this adapter and a ",
                         "recognized placeholder; found ", if (any(evidence)) paste(names(evidence)[evidence], collapse = ", ") else "none")))
  }
  list(owned = TRUE, reason = NA_character_)
}

report_save <- function(root, name, manifest_status, replaced) {
  message(
    if (replaced) "Replaced" else "Saved", " Arrow resource '", name, "':\n",
    "  inst/extdata/", resource_dir_name(name), "/\n",
    "  data/", name, ".rda (placeholder)\n",
    "  inst/projectData/manifest.dcf (", paste(manifest_status, collapse = ", "), ")"
  )
  r_files <- list.files(file.path(root, "R"), pattern = "\\.[Rr]$", full.names = TRUE)
  documented <- any(vapply(r_files, function(f) {
    any(grepl(paste0("^\\s*[\"'`]", name, "[\"'`]\\s*$"), readLines(f, warn = FALSE)))
  }, NA))
  if (!documented) {
    message("No documentation topic for '", name, "' found in R/. Add a roxygen2 block ending in \"",
            name, "\" (usually in R/data.R) and run devtools::document().")
  }
  invisible()
}
