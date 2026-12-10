# Reconciliation of this adapter's records in the shared manifest, and the
# placeholder objects in data/.

manifest_fields <- c(
  "ManifestVersion", "Resource", "Loader", "Source", "Objects", "Title", "HelpTopic",
  "Options", "AdapterPackage", "AdapterExport", "RecordedClass"
)

placeholder_class <- "projectData_arrow_placeholder"
changed_statuses <- c("added", "updated", "removed")

manifest_error <- function(..., class = NULL) {
  abort_pdarrow(..., class = c(class, "projectData.arrow_manifest_error"))
}

# ---- reading -------------------------------------------------------------

parse_options_field <- function(x, resource, fail) {
  if (is.na(x)) return(NULL)
  pairs <- strsplit(trimws(strsplit(x, ";", fixed = TRUE)[[1L]]), "=", fixed = TRUE)
  ok <- vapply(pairs, function(p) length(p) >= 2L && nzchar(p[[1L]]), NA)
  if (!all(ok)) fail("resource '", resource, "' has a malformed Options field")
  stats::setNames(
    lapply(pairs, function(p) trimws(paste(p[-1L], collapse = "="))),
    vapply(pairs, function(p) trimws(p[[1L]]), "")
  )
}

read_existing_manifest <- function(manifest) {
  if (!file.exists(manifest)) return(list())
  fail <- function(...) {
    manifest_error("The existing manifest cannot be used and was not modified:\n", ..., "\n(", manifest, ")")
  }
  m <- tryCatch(read.dcf(manifest), error = function(e) fail("not readable as DCF (", conditionMessage(e), ")"))
  unknown <- setdiff(colnames(m), manifest_fields)
  if (length(unknown)) fail("unknown field(s) ", paste0("'", unknown, "'", collapse = ", "))
  get <- function(i, f) if (f %in% colnames(m)) unname(m[i, f]) else NA_character_
  if (!nrow(m) || is.na(get(1L, "ManifestVersion"))) fail("the first record must contain ManifestVersion")
  if (!identical(get(1L, "ManifestVersion"), "1")) {
    fail("unsupported ManifestVersion '", get(1L, "ManifestVersion"), "' (supported: 1)")
  }
  rows <- seq_len(nrow(m))[-1L]
  ids <- vapply(rows, function(i) get(i, "Resource"), "")
  if (anyNA(ids)) fail("every resource record needs a Resource field")
  if (anyDuplicated(ids)) {
    fail("duplicate Resource ", paste0("'", unique(ids[duplicated(ids)]), "'", collapse = ", "),
         " declared more than once")
  }
  lapply(rows, function(i) {
    resource <- get(i, "Resource")
    loader <- get(i, "Loader")
    if (is.na(loader)) fail("resource '", resource, "' needs a Loader")
    objects <- if (!is.na(get(i, "Objects"))) trimws(strsplit(get(i, "Objects"), ",", fixed = TRUE)[[1L]])
    n <- max(1L, length(objects))
    one <- function(f) rep(get(i, f), n)
    adapter <- if (!is.na(get(i, "AdapterPackage"))) {
      list(package = get(i, "AdapterPackage"),
           export = if (is.na(get(i, "AdapterExport"))) "projectData_loaders" else get(i, "AdapterExport"))
    }
    list(
      resource = resource, loader = loader, source = get(i, "Source"), objects = objects,
      options = parse_options_field(get(i, "Options"), resource, fail),
      title = one("Title"), help_topic = one("HelpTopic"), recorded_class = one("RecordedClass"),
      adapter = adapter, origin = "manifest"
    )
  })
}

# ---- placeholders ----------------------------------------------------------

make_placeholder <- function(name, package) {
  structure(
    c(
      dataset = name,
      package = package,
      status = "This object is a placeholder, not the actual Arrow Dataset or Table.",
      storage = "The real data are stored separately as an Arrow resource in this package.",
      step_1 = sprintf("Remove this placeholder from the global environment: rm(%s)", name),
      step_2 = sprintf("Attach the data package: projectData::data_attach(\"%s\")", package),
      step_3 = sprintf("Use the real dataset: %s", name),
      alternative = sprintf("Or retrieve it explicitly: projectData::data_get(\"%s\", package = \"%s\")", name, package),
      requires = "Required packages: projectData, projectData.arrow, arrow",
      install = "Install if missing: remotes::install_github(\"blaserlab/projectData.arrow\")"
    ),
    class = placeholder_class, object_name = name, package = package
  )
}

write_placeholder <- function(path, name, package) {
  env <- new.env(parent = emptyenv())
  assign(name, make_placeholder(name, package), envir = env)
  save(list = name, envir = env, file = path, version = 2)
  invisible(path)
}

# A placeholder is tiny; refuse to load anything larger when probing a dataset
# file we did not write.
is_our_placeholder <- function(path, name) {
  if (!file.exists(path) || file.size(path) > 65536) return(FALSE)
  env <- new.env(parent = emptyenv())
  loaded <- tryCatch(load(path, envir = env), error = function(e) character())
  identical(loaded, name) && {
    obj <- get(name, envir = env)
    is.character(obj) && inherits(obj, placeholder_class) && identical(attr(obj, "object_name"), name)
  }
}

# Which file(s) in data/ would define the object `name`?
data_candidates <- function(root, name) {
  dir <- file.path(root, "data")
  if (!dir.exists(dir)) return(character())
  files <- list.files(dir, all.files = TRUE, no.. = TRUE)
  stems <- sub("\\.[^.]*$", "", files)
  files[stems == name]
}

placeholder_status <- function(root, name) {
  found <- data_candidates(root, name)
  if (!length(found)) {
    return(list(status = "no_placeholder", reason = paste0("no data/", name, ".rda placeholder")))
  }
  if (!identical(found, paste0(name, ".rda"))) {
    return(list(status = "not_placeholder",
                reason = paste0("data/ holds ", paste(found, collapse = ", "), " for '", name, "', not a single ", name, ".rda")))
  }
  if (!is_our_placeholder(file.path(root, "data", found), name)) {
    return(list(status = "not_placeholder",
                reason = paste0("data/", found, " is not a placeholder written by this package; it is left alone")))
  }
  list(status = "discovered", reason = NA_character_)
}

# ---- discovery on disk ---------------------------------------------------------

empty_found <- function() {
  data.frame(resource = character(), status = character(), reason = character(),
             access = character(), stringsAsFactors = FALSE)
}

discover_owned_resources <- function(root) {
  extdata <- file.path(root, "inst", "extdata")
  if (!dir.exists(extdata)) return(empty_found())
  dirs <- sort(list.files(extdata, pattern = paste0("\\", resource_suffix, "$")))
  rows <- lapply(dirs, function(d) {
    name <- sub(paste0("\\", resource_suffix, "$"), "", d)
    full <- file.path(extdata, d)
    if (is_symlink(full) || !dir.exists(full) || !file.exists(file.path(full, metadata_file))) return(NULL)
    row <- function(status, reason = NA_character_, access = NA_character_) {
      data.frame(resource = name, status = status, reason = reason, access = access, stringsAsFactors = FALSE)
    }
    if (!identical(make.names(name), name)) {
      return(row("invalid", paste0("'", name, "' is not a syntactically valid R object name")))
    }
    r <- read_resource(full)
    if (!is.null(r$problem)) return(row("invalid", r$problem))
    verdict <- check_resource(full, name)
    if (!isTRUE(verdict)) return(row("invalid", verdict))
    ph <- placeholder_status(root, name)
    row(ph$status, ph$reason, r$meta$access)
  })
  rows <- rows[!vapply(rows, is.null, NA)]
  if (!length(rows)) return(empty_found())
  out <- do.call(rbind, rows)
  rownames(out) <- NULL
  out
}

# Discovery omits directories without a marker, so an absent row does not mean the
# directory is gone. For a record's canonical location, report why an existing
# entry is unusable, or NULL when nothing is there. Never registers anything.
canonical_location_problem <- function(root, resource) {
  extdata <- file.path(root, "inst", "extdata")
  full <- file.path(extdata, paste0(resource, resource_suffix))
  if (!identical(make.names(resource), resource)) return(NULL)
  if (is_symlink(full)) return("the resource directory is a symbolic link")
  if (!file.exists(full)) return(NULL)
  if (!is_inside(full, extdata)) return("the resource directory resolves outside inst/extdata")
  if (!dir.exists(full)) return("the expected resource directory is a file")
  read_resource(full)$problem
}

# ---- planning --------------------------------------------------------------------

# `HelpTopic` defaults to the object name, which is the alias projectData's
# data_help() looks up. It is set even when no Rd page exists yet: the data package
# supplies the matching `\alias{<name>}` (roxygen does so for a documented object).
desired_descriptor <- function(resource, access) {
  list(
    resource = resource, loader = loader_ids[[access]], source = paste0("extdata/", resource, resource_suffix),
    objects = resource, help_topic = resource, recorded_class = recorded_classes[[access]],
    adapter = list(package = "projectData.arrow", export = "projectData_loaders")
  )
}

update_descriptor <- function(current, desired) {
  new <- current
  for (f in c("loader", "source", "objects", "recorded_class", "adapter")) new[[f]] <- desired[[f]]
  new$title <- new$title[1L]
  # An explicit nonempty topic is the author's and is kept, even when it differs
  # from the object name; only a missing or blank one is filled in.
  topic <- new$help_topic[1L]
  new$help_topic <- if (is.na(topic) || !nzchar(trimws(topic))) desired$help_topic else topic
  new
}

descriptor_key <- function(d) {
  d[c("resource", "loader", "source", "objects", "options", "title", "help_topic", "recorded_class", "adapter")]
}

# `prune_stale = FALSE` keeps stale records of this adapter and lists them in
# `$stale`, for the caller to refuse; `TRUE` drops them and reports "removed".
plan_manifest <- function(existing, found, root, prune_stale = FALSE) {
  descriptors <- existing
  report <- list()
  add_report <- function(resource, status, detail = "") {
    report[[length(report) + 1L]] <<- data.frame(resource = resource, status = status, detail = detail,
                                                 stringsAsFactors = FALSE)
  }
  mine <- function(d) d$loader %in% loader_ids
  object_owner <- function(object, except = NA_integer_) {
    for (i in seq_along(descriptors)) {
      if (!identical(i, except) && object %in% descriptors[[i]]$objects) return(descriptors[[i]]$resource)
    }
    NA_character_
  }
  # Eligible for pruning: a record of this adapter that points at its own canonical
  # resource directory, where the directory or the placeholder is gone. A directory
  # that exists but is unmarked or invalid is damaged, not stale, and is kept.
  damaged <- character()
  stale <- vapply(descriptors, function(d) {
    if (!mine(d) || !identical(d$source, paste0("extdata/", d$resource, resource_suffix))) return(NA_character_)
    row <- match(d$resource, found$resource)
    # Discovery has no row for a missing marker and an "invalid" row for a malformed
    # one. Either way, an existing record with marker damage is kept as found.
    if (is.na(row) || identical(found$status[row], "invalid")) {
      problem <- canonical_location_problem(root, d$resource)
      if (!is.null(problem)) {
        damaged[[d$resource]] <<- problem
        return(NA_character_)
      }
      if (!is.na(row)) return(NA_character_)
      paste0("no resource directory inst/extdata/", d$resource, resource_suffix)
    } else if (identical(found$status[row], "no_placeholder")) {
      paste0("no placeholder data/", d$resource, ".rda")
    } else {
      NA_character_
    }
  }, "")
  ids <- vapply(descriptors, function(d) d$resource, "")
  no_placeholder <- grepl("^no placeholder", stale)
  stale_table <- data.frame(
    resource = ids[!is.na(stale)], loader = vapply(descriptors, function(d) d$loader, "")[!is.na(stale)],
    reason = stale[!is.na(stale)],
    expected = ifelse(no_placeholder, paste0("data/", ids, ".rda"), paste0("inst/extdata/", ids, resource_suffix))[!is.na(stale)],
    stringsAsFactors = FALSE
  )
  removed_for_placeholder <- character()
  if (prune_stale) {
    for (i in which(!is.na(stale))) add_report(descriptors[[i]]$resource, "removed", stale[[i]])
    removed_for_placeholder <- ids[no_placeholder]
    descriptors <- descriptors[is.na(stale)]
  }
  for (id in names(damaged)) add_report(id, "skipped", damaged[[id]])
  for (i in seq_len(nrow(found))) {
    r <- found[i, , drop = FALSE]
    if (!identical(r$status, "discovered")) {
      if (!r$resource %in% c(removed_for_placeholder, names(damaged))) add_report(r$resource, "skipped", r$reason)
      next
    }
    desired <- desired_descriptor(r$resource, r$access)
    ids <- vapply(descriptors, function(d) d$resource, "")
    pos <- match(r$resource, ids)
    owner <- object_owner(r$resource, except = pos)
    if (!is.na(owner)) {
      add_report(r$resource, "conflict", paste0("object '", r$resource, "' is already declared by resource '", owner, "'"))
    } else if (is.na(pos)) {
      descriptors[[length(descriptors) + 1L]] <- desired
      add_report(r$resource, "added")
    } else if (!mine(descriptors[[pos]])) {
      add_report(r$resource, "conflict",
                 paste0("resource is already assigned to loader '", descriptors[[pos]]$loader, "'"))
    } else {
      updated <- update_descriptor(descriptors[[pos]], desired)
      if (identical(descriptor_key(updated), descriptor_key(descriptors[[pos]]))) {
        add_report(r$resource, "unchanged")
      } else {
        descriptors[[pos]] <- updated
        add_report(r$resource, "updated")
      }
    }
  }
  report <- if (length(report)) {
    do.call(rbind, report)
  } else {
    data.frame(resource = character(), status = character(), detail = character(), stringsAsFactors = FALSE)
  }
  list(descriptors = descriptors, report = report, stale = stale_table, damaged = names(damaged))
}

# Stale records are never dropped implicitly. Refuses, before anything is written,
# with each resource, the path that is missing and the ways out.
refuse_stale <- function(plan, root) {
  stale <- plan$stale
  if (!nrow(stale)) return(invisible())
  manifest_error(
    "The manifest records Arrow resources whose files are missing, so nothing was written or changed:\n",
    paste0("  '", stale$resource, "' (", stale$loader, "): expected '", file.path(root, stale$expected),
           "' (", stale$reason, ")", collapse = "\n"), "\n",
    "Restore the missing file(s), for example from version control, and run again. To delete these records ",
    "on purpose, run write_arrow_manifest(package_dir = \"", root, "\", prune_stale = TRUE); that removes only ",
    "stale records of this adapter and keeps everything else.",
    class = "projectData.arrow_stale_manifest"
  )
}

plan_changes <- function(plan) any(plan$report$status %in% changed_statuses)

# ---- writing -----------------------------------------------------------------------

# Runs `expr` with this adapter's loaders available to projectData's writer.
# Declarations the caller already registered are used as they are: their
# callbacks and closure state cannot be reconstructed from the public registry, so
# they are never replaced. Only missing loaders are added, and removed again on
# exit. Cleanup is armed before the first registry change, and an id is noted
# before its addition is attempted so an interrupt cannot strand a registration.
with_loaders_registered <- function(expr) {
  declared <- projectData_loaders()
  have <- projectData::data_loaders()$id
  touched <- character()
  on.exit({
    now <- projectData::data_loaders()$id
    for (id in intersect(touched, now)) try(projectData::data_loader_remove(id), silent = TRUE)
  }, add = TRUE)
  for (l in declared[!vapply(declared, function(l) l$id, "") %in% have]) {
    touched <- c(touched, l$id)
    projectData::data_loader_add(l)
  }
  expr
}

# Splits manifest lines into records, named by Resource. Following DCF, records are
# separated by empty or whitespace-only lines, and each record's Resource is what
# read.dcf() parses from it. The record's own lines are kept verbatim.
manifest_records <- function(lines) {
  blank <- grepl("^[[:blank:]]*$", lines)
  blocks <- unname(split(lines[!blank], cumsum(blank)[!blank]))
  ids <- vapply(blocks, function(b) {
    con <- textConnection(b)
    on.exit(close(con))
    id <- tryCatch(read.dcf(con, fields = "Resource")[1L, "Resource"], error = function(e) NA_character_)
    unname(id)
  }, "")
  stats::setNames(blocks, ids)
}

# An id that no registered loader has, so projectData skips only the loader's own
# validator. Chosen against the live registry: a caller may have registered any
# fixed id, and its callback must never be invoked or replaced by the waiver.
unregistered_loader_id <- function() {
  taken <- projectData::data_loaders()$id
  repeat {
    # tempfile() names do not touch the caller's random number stream.
    id <- paste0("projectData.arrow::", basename(tempfile("waived-")))
    if (!id %in% taken) return(id)
  }
}

# Writes `descriptors` to `file` (not necessarily the manifest) with projectData's
# validated writer, which also reads the text back to confirm it round-trips.
#
# `tolerate` names damaged resources whose records are kept as found in
# `existing`. Their validation is waived for this write only, without touching the
# registry: the writer validates the other records with whatever loader is
# registered, and the kept records are carried over verbatim from `existing`.
write_manifest_candidate <- function(descriptors, file, root, tolerate = character(), existing = NULL) {
  write_validated <- function(d, to) {
    with_loaders_registered(
      withCallingHandlers(
        projectData::data_manifest_write(d, to, root = root, overwrite = TRUE),
        projectData_validation_skipped = function(m) invokeRestart("muffleMessage")
      )
    )
  }
  tryCatch({
    ids <- vapply(descriptors, function(d) d$resource, "")
    kept <- ids %in% tolerate
    if (!any(kept)) {
      write_validated(descriptors, file)
    } else {
      scratch <- tempfile("healthy-", tmpdir = dirname(file), fileext = ".dcf")
      on.exit(unlink(scratch), add = TRUE)
      healthy <- if (any(!kept)) {
        write_validated(descriptors[!kept], scratch)
        manifest_records(readLines(scratch))
      }
      old <- manifest_records(if (!is.null(existing) && file.exists(existing)) readLines(existing))
      missing <- setdiff(ids[kept], names(old))
      if (length(missing)) {
        stop("kept record(s) ", paste0("'", missing, "'", collapse = ", "), " not found in the existing manifest")
      }
      records <- c(healthy, old)[ids]
      assemble <- function(records) c("ManifestVersion: 1", unlist(lapply(records, function(r) c("", r)), use.names = FALSE))
      writeLines(assemble(records), file)
      # Validate the whole candidate with projectData's own reader, which applies
      # the metadata rules to every record and the rules that span records (unique
      # resources and object names). Loader validators already ran once, in the
      # writer above, for the healthy records, and cannot run for the damaged
      # ones. read.dcf() takes the last occurrence of a repeated field, so the
      # scratch copy appends a Loader no loader has to every record, while the
      # candidate keeps the original lines. What a kept record's validator would
      # check from the manifest alone is then checked here.
      waiver <- paste0("Loader: ", unregistered_loader_id())
      waived <- lapply(records, c, waiver)
      checked <- tempfile("waived-", tmpdir = dirname(file), fileext = ".dcf")
      on.exit(unlink(checked), add = TRUE)
      writeLines(assemble(waived), checked)
      back <- withCallingHandlers(
        projectData::data_manifest_validate(checked, root = root),
        projectData_validation_skipped = function(m) invokeRestart("muffleMessage")
      )
      for (d in back[kept]) {
        verdict <- check_descriptor_fields(d)
        if (!isTRUE(verdict)) stop("resource '", d$resource, "': ", verdict, call. = FALSE)
      }
      if (!identical(vapply(back, function(d) d$resource, ""), ids)) {
        stop("the assembled manifest does not reproduce the planned records")
      }
    }
  },
    error = function(e) {
      manifest_error(
        "The resulting manifest is not valid, so the manifest was not modified:\n", conditionMessage(e),
        "\nThis package only repairs its own entries (loaders ", paste(loader_ids, collapse = ", "),
        "); fix other entries by hand."
      )
    }
  )
  invisible(file)
}

report_manifest_changes <- function(plan, written, warn = TRUE, except = character()) {
  report <- plan$report
  shown <- report[!report$resource %in% except, , drop = FALSE]
  if (written && any(shown$status %in% changed_statuses)) {
    list_status <- function(status, label) {
      ids <- shown$resource[shown$status == status]
      if (length(ids)) paste0("  ", label, ": ", paste(ids, collapse = ", "))
    }
    n_other <- sum(!vapply(plan$descriptors, function(d) d$loader %in% loader_ids, NA))
    message(paste(c(
      "projectData.arrow: manifest updated",
      list_status("added", "Added"), list_status("updated", "Updated"), list_status("removed", "Removed stale"),
      if (!length(plan$descriptors)) "  No resources remain; the manifest file was removed",
      if (n_other) paste0("  Preserved: ", n_other, " unrelated resource", if (n_other != 1L) "s")
    ), collapse = "\n"))
  }
  if (warn) {
    for (status in c("skipped", "conflict")) {
      rows <- report[report$status == status, , drop = FALSE]
      if (!nrow(rows)) next
      text <- if (identical(status, "skipped")) {
        "Skipped Arrow resources (not registered):\n"
      } else {
        "Conflicts with existing manifest entries (left unchanged):\n"
      }
      warning(structure(class = c(paste0("projectData.arrow_", status), "warning", "condition"), list(
        message = paste0(text, paste0("  ", rows$resource, ": ", rows$detail, collapse = "\n")), call = NULL
      )))
    }
  }
  invisible()
}
