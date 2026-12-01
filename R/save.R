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
#' @section Safety:
#' Saves are staged and verified before any file in the package is touched. A
#' failed or interrupted save is rolled back, immediately or by the next writer.
#' Only a resource this package can demonstrably show it wrote is ever
#' replaced, and then only with `overwrite = TRUE`. Foreign placeholders,
#' conflicting manifest owners and malformed manifests abort the save before
#' anything is written. Concurrent writers are serialized by a lock directory
#' at the package root (`.projectData.arrow-lock`); staging directories are
#' named `.projectData.arrow-stage-*`. Add `^\\.projectData\\.arrow-` to
#' `.Rbuildignore`.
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
#'   `removed_stale`, `format` and `access`.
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
  keep_stage <- FALSE
  on.exit({
    if (!is.null(stage) && !keep_stage) remove_tree(stage)
    release_lock(lock)
  }, add = TRUE)
  recover_interrupted(root)

  manifest <- manifest_path(root)
  existing <- read_existing_manifest(manifest)
  dest <- file.path(root, "inst", "extdata", resource_dir_name(name))
  if (identical(plan$kind, "files") && any(is_inside(plan$inp$files, dest))) {
    save_error("The input lies inside the resource being written ('", dest, "'); copy it elsewhere first.")
  }
  target <- check_save_targets(root, name, overwrite, existing)

  found <- discover_owned_resources(root)
  found <- rbind(
    found[found$resource != name, , drop = FALSE],
    data.frame(resource = name, status = "discovered", reason = NA_character_, access = plan$access,
               stringsAsFactors = FALSE)
  )
  manifest_plan <- plan_manifest(existing, found)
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

  outcome <- commit_transaction(
    root, stage, manifest, manifest_plan,
    place = list(list(from = staged, to = dest),
                 list(from = staged_placeholder, to = file.path(root, "data", paste0(name, ".rda")))),
    old = c(target$resource, target$placeholders)
  )
  if (!is.null(outcome$error)) {
    keep_stage <- !isTRUE(outcome$restored)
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
    removed_stale = manifest_plan$report$resource[manifest_plan$report$status == "removed"],
    format = plan$format, access = plan$access
  ))
}

#' Reconcile the manifest with the Arrow resources in a data package
#'
#' Scans `inst/extdata/*.pdarrow` for valid, marked resources that have a
#' recognized placeholder in `data/`, and brings this adapter's records in
#' `inst/projectData/manifest.dcf` into agreement. Records belonging to other
#' adapters or written by hand, and descriptive fields such as `Title`, are
#' preserved. The function is idempotent: a second run leaves the manifest
#' byte-for-byte unchanged.
#'
#' Stale records for this adapter (no resource directory, or no placeholder)
#' are reported with a warning of class `projectData.arrow_stale` and dropped.
#' Resources that cannot be registered, and conflicts with entries owned by
#' someone else, are reported with warnings and left alone. A malformed
#' manifest aborts the call before anything is written.
#'
#' @param package_dir The data package source directory.
#'
#' @return Invisibly, a data frame with one row per resource and the columns
#'   `resource`, `status` (`"added"`, `"updated"`, `"unchanged"`, `"removed"`,
#'   `"skipped"` or `"conflict"`) and `detail`, with attributes `manifest`
#'   (the manifest path) and `written` (whether the file changed).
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
write_arrow_manifest <- function(package_dir = ".") {
  root <- check_package_source(package_dir, call = sys.call())
  manifest <- manifest_path(root)
  lock <- acquire_lock(root)
  stage <- NULL
  keep_stage <- FALSE
  on.exit({
    if (!is.null(stage) && !keep_stage) remove_tree(stage)
    release_lock(lock)
  }, add = TRUE)
  recover_interrupted(root)

  existing <- read_existing_manifest(manifest)
  plan <- plan_manifest(existing, discover_owned_resources(root))
  written <- FALSE
  if (plan_changes(plan)) {
    stage <- tempfile(stage_prefix, tmpdir = root)
    dir.create(stage)
    outcome <- commit_transaction(root, stage, manifest, plan)
    if (!is.null(outcome$error)) {
      keep_stage <- !isTRUE(outcome$restored)
      manifest_error(conditionMessage(outcome$error))
    }
    written <- outcome$written
  }
  report_manifest_changes(plan, written)
  invisible(structure(plan$report, manifest = manifest, written = written))
}

# ---- save helpers -------------------------------------------------------------

# Establishes what may be replaced. Refuses before any write.
check_save_targets <- function(root, name, overwrite, existing) {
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
  if (!overwrite) {
    abort_pdarrow("Resource '", name, "' already exists; use `overwrite = TRUE` to replace it. Nothing was written.",
                  class = "projectData.arrow_exists")
  }
  list(resource = dest, placeholders = placeholders, replaced = TRUE)
}

# At least two independent pieces of evidence that this package wrote `dest`.
resource_ownership <- function(dest, name, record, has_placeholder) {
  refuse <- function(reason) list(owned = FALSE, reason = reason)
  if (is_symlink(dest)) return(refuse("it is a symbolic link"))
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
