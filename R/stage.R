# Building a resource inside a staging directory, before anything in the package
# source tree is touched.

hidden_segment <- function(rel) {
  any(vapply(strsplit(rel, "/", fixed = TRUE)[[1L]], function(s) {
    startsWith(s, ".") || startsWith(s, "_") || s != trimws(s)
  }, NA))
}

# Input file(s) for a path argument, as absolute paths plus payload-relative names.
collect_input_files <- function(x) {
  if (!file.exists(x)) save_error("Input path '", x, "' does not exist.")
  src <- real_path(x)
  if (!dir.exists(src)) {
    return(list(files = src, rel = basename(src), root = dirname(src)))
  }
  tree <- list_tree(src)
  bad <- tree[tree$kind %in% c("symlink", "other"), "path"]
  if (length(bad)) {
    save_error("The input directory contains symbolic links or special files, which are not copied: ",
               paste(utils::head(bad, 3L), collapse = ", "), ".")
  }
  rel <- tree$path[tree$kind == "file"]
  if (!length(rel)) save_error("The input directory '", x, "' contains no files.")
  rel <- sort(rel)
  list(files = file.path(src, rel), rel = rel, root = src)
}

check_fragment_names <- function(rel) {
  bad <- !is_plain_relative(rel) | vapply(rel, hidden_segment, NA)
  if (any(bad)) {
    save_error(
      "Fragment name(s) cannot be stored: ", paste(utils::head(rel[bad], 3L), collapse = ", "),
      ". Names must be plain relative paths, must not start with '.' or '_' (Arrow skips such files) ",
      "and must not have leading or trailing blanks."
    )
  }
}

detect_file_formats <- function(files) {
  lapply(files, function(f) {
    bin <- sniff_binary_format(f)
    if (!is.na(bin)) return(list(label = bin, codec = NA_character_))
    txt <- sniff_text_format(f)
    list(label = txt$format, codec = txt$codec)
  })
}

# Resolves the user's `format` against what the files really are.
resolve_file_format <- function(requested, files) {
  detected <- detect_file_formats(files)
  labels <- vapply(detected, function(d) d$label, "")
  codecs <- unique(stats::na.omit(vapply(detected, function(d) d$codec, "")))
  binary <- !is.na(vapply(files, sniff_binary_format, ""))
  if (is.null(requested)) {
    if (anyNA(labels)) {
      save_error("Cannot infer the format of: ", paste(utils::head(basename(files[is.na(labels)]), 3L), collapse = ", "),
                 ". Pass `format` (parquet, ipc, feather1, ipc_stream, csv, tsv, delimited, ndjson).")
    }
    if (length(unique(labels)) != 1L) {
      save_error("The input mixes formats (", paste(unique(labels), collapse = ", "), "); a resource holds one format.")
    }
    requested <- labels[[1L]]
  } else if (identical(requested, "feather")) {
    if (!all(labels %in% c("feather1", "ipc")) || length(unique(labels)) != 1L) {
      save_error("`format = \"feather\"` needs Feather files of one version; found ",
                 paste(unique(labels), collapse = ", "), ". Use feather1 or ipc to be explicit.")
    }
    requested <- labels[[1L]]
  } else if (requested %in% c("parquet", "ipc", "feather1", "ipc_stream")) {
    if (!all(labels == requested)) {
      save_error("`format = \"", requested, "\"` does not match the file contents (found ",
                 paste(unique(labels), collapse = ", "), ").")
    }
  } else if (any(binary)) {
    save_error("`format = \"", requested, "\"` is a text format but the input contains binary ",
               "Arrow or Parquet files.")
  }
  format <- switch(requested, tsv = , delimited = "csv", requested)
  list(format = format, requested = requested, codec = codecs)
}

physical_names_check <- function(physical, partition_fields) {
  clash <- intersect(names(physical), partition_fields)
  if (length(clash)) {
    save_error("Partition field(s) ", paste(clash, collapse = ", "),
               " also exist as physical columns in the files; a partition key must be absent from the data files.")
  }
}

fragment_factory <- function(path, format, parse_options, file_schema = NULL) {
  arrow::FileSystemDatasetFactory$create(
    arrow::LocalFileSystem$create(),
    paths = path,
    format = file_format(format, parse_options, file_schema)
  )
}

describe_schema_diff <- function(a, b) {
  only_a <- setdiff(names(a), names(b))
  only_b <- setdiff(names(b), names(a))
  both <- intersect(names(a), names(b))
  differ <- both[vapply(both, function(f) !a$GetFieldByName(f)$Equals(b$GetFieldByName(f)), NA)]
  paste(c(
    if (length(only_a)) paste0("missing in the later fragment: ", paste(only_a, collapse = ", ")),
    if (length(only_b)) paste0("extra in the later fragment: ", paste(only_b, collapse = ", ")),
    if (length(differ)) paste0("type or nullability differs: ", paste(differ, collapse = ", ")),
    if (!length(only_a) && !length(only_b) && !length(differ)) "column order differs"
  ), collapse = "; ")
}

# Reads each fragment's own schema, requires them to agree, and returns it.
establish_physical_schema <- function(paths, rel, format, parse_options, user_schema) {
  scan_one <- function(p) {
    tryCatch(
      fragment_factory(p, format, parse_options, user_schema)$Finish(schema = user_schema),
      error = function(e) {
        extra <- if (identical(format, "json")) " JSON resources must be newline-delimited records; a top-level array is rejected." else ""
        save_error("Could not read '", basename(p), "' as ", format, ": ", conditionMessage(e), extra)
      }
    )
  }
  datasets <- lapply(paths, scan_one)
  schemas <- lapply(datasets, function(d) d$schema)
  for (i in seq_along(schemas)[-1L]) {
    if (!schemas[[i]]$Equals(schemas[[1L]], check_metadata = FALSE)) {
      save_error("Schema mismatch: fragment '", rel[[i]], "' differs from '", rel[[1L]], "' (",
                 describe_schema_diff(schemas[[1L]], schemas[[i]]), ").", class = "projectData.arrow_schema_error")
    }
  }
  if (!is.null(user_schema)) {
    # Parsing against a declared schema only fails when data are read.
    for (i in seq_along(datasets)) {
      tryCatch(
        arrow::as_arrow_table(utils::head(datasets[[i]], 5L)),
        error = function(e) {
          save_error("Fragment '", rel[[i]], "' does not parse with the declared `schema`: ",
                     conditionMessage(e), class = "projectData.arrow_schema_error")
        }
      )
    }
  }
  schemas[[1L]]
}

# The fields of the header row of a delimited file, read as data by the same
# Arrow reader the Dataset will use (so with the stored delimiter, quoting and
# skipped rows), as text columns of the width the declared schema expects. Only
# the first parser block is read. Returns NULL if the row cannot be read at
# that width, and character() if the file has no row after the skipped ones.
csv_header_fields <- function(path, parse_options, expected) {
  as_text <- do.call(arrow::schema, lapply(expected, function(n) arrow::field(n, arrow::utf8())))
  parse_options$header <- FALSE
  first <- tryCatch(
    arrow::as_arrow_table(utils::head(fragment_factory(path, "csv", parse_options, as_text)$Finish(schema = as_text), 1L)),
    error = function(e) NULL
  )
  if (is.null(first)) return(NULL)
  if (first$num_rows < 1L) return(character())
  vapply(as.data.frame(first), function(v) if (is.na(v[[1L]])) "<empty>" else as.character(v[[1L]]), "", USE.NAMES = FALSE)
}

# A Dataset built with a declared schema skips the header row without reading
# it, so it cannot tell what the file called its columns. Compare every
# fragment's own header with the physical schema (partition fields excluded).
check_csv_headers <- function(paths, rel, parse_options, expected) {
  if (!isTRUE(parse_options$header)) return(invisible())
  for (i in seq_along(paths)) {
    got <- csv_header_fields(paths[[i]], parse_options, expected)
    if (!identical(got, expected)) {
      save_error(
        "The header of fragment '", rel[[i]], "' does not match the declared `schema`: ",
        if (is.null(got)) paste0("it does not have the ", length(expected), " column(s) the schema declares")
        else paste0("the file has (", paste(got, collapse = ", "), ")"),
        " but the schema's file columns are (", paste(expected, collapse = ", "), "), in this order. ",
        "Fix the file or the `schema`; if the first row is not a header to match, use ",
        "`parse_options = list(header = FALSE, skip_rows = <rows to skip>)`. Nothing was written.",
        class = "projectData.arrow_schema_error"
      )
    }
  }
  invisible()
}

combine_schema <- function(physical, partition_types) {
  fields <- c(
    lapply(names(physical), function(f) physical$GetFieldByName(f)),
    lapply(names(partition_types), function(f) arrow::field(f, partition_types[[f]]))
  )
  out <- do.call(arrow::schema, fields)
  if (length(physical$metadata)) out <- out$WithMetadata(physical$metadata)
  out
}

copy_payload <- function(files, rel, dest) {
  for (i in seq_along(files)) {
    target <- file.path(dest, payload_dir, rel[[i]])
    dir.create(dirname(target), recursive = TRUE, showWarnings = FALSE)
    ok <- file.copy(files[[i]], target, overwrite = FALSE, copy.mode = FALSE)
    if (!isTRUE(ok) || !identical(file.size(target), file.size(files[[i]]))) {
      save_error("Could not copy '", files[[i]], "' into the staging area.")
    }
  }
}

make_inventory <- function(dest) {
  rel <- list.files(file.path(dest, payload_dir), recursive = TRUE, all.files = TRUE, no.. = TRUE)
  rel <- sort(rel)
  full <- file.path(dest, payload_dir, rel)
  data.frame(
    path = paste0(payload_dir, "/", rel),
    bytes = as.numeric(file.size(full)),
    md5 = unname(tools::md5sum(full)),
    stringsAsFactors = FALSE
  )
}

# Writes an in-memory object into payload/ (Parquet by default, IPC on request).
write_object_payload <- function(x, dest, format, partition_cols) {
  dir.create(file.path(dest, payload_dir), recursive = TRUE)
  ext <- if (identical(format, "parquet")) "parquet" else "arrow"
  schema <- x$schema
  empty <- (inherits(x, "ArrowTabular") && x$num_rows == 0L)
  if (!empty) {
    arrow::write_dataset(
      x, file.path(dest, payload_dir), format = if (identical(format, "parquet")) "parquet" else "ipc",
      partitioning = partition_cols, hive_style = TRUE,
      basename_template = paste0("part-{i}.", ext), existing_data_behavior = "error"
    )
  }
  if (!length(list.files(file.path(dest, payload_dir), recursive = TRUE))) {
    if (length(partition_cols)) {
      save_error("The object has no rows, so it cannot be written with partition columns.")
    }
    zero <- arrow::arrow_table(schema = schema)
    out <- file.path(dest, payload_dir, paste0("part-0.", ext))
    if (identical(format, "parquet")) arrow::write_parquet(zero, out) else arrow::write_ipc_file(zero, out)
  }
  invisible(NULL)
}

classify_object <- function(x) {
  if (is.data.frame(x)) return(arrow::as_arrow_table(x))
  if (inherits(x, c("Table", "RecordBatch", "Dataset"))) return(x)
  NULL
}

# Everything decided before the first byte is written. Errors here leave no trace.
plan_save <- function(x, format, access, schema, partitioning, parse_options) {
  requested <- canonical_format(format)
  if (!is_string(access) || !access %in% c("auto", "dataset", "table")) {
    save_error("`access` must be \"auto\", \"dataset\" or \"table\".")
  }
  if (!is.null(schema) && !inherits(schema, "Schema")) save_error("`schema` must be an arrow Schema or NULL.")
  if (!is.list(parse_options)) save_error("`parse_options` must be a named list.")

  object <- if (is.character(x) && length(x) == 1L) NULL else classify_object(x)
  if (is.null(object) && !(is.character(x) && length(x) == 1L && !is.na(x))) {
    save_error("`x` must be a path to a file or directory, a data.frame, an Arrow Table or RecordBatch, ",
               "or an Arrow Dataset.")
  }
  spec <- normalize_partitioning(partitioning, is_object = !is.null(object))

  if (!is.null(object)) {
    if (!is.null(schema)) save_error("`schema` applies to file inputs; cast the object before saving it.")
    fmt <- requested %||% "parquet"
    if (fmt == "feather") fmt <- "ipc"
    if (!fmt %in% c("parquet", "ipc")) {
      save_error(
        "Cannot write an object as '", fmt, "': objects are written as Parquet (the default) or an IPC file ",
        "(`format = \"ipc\"`). To store ", fmt, " data, write the file yourself and pass its path."
      )
    }
    normalize_parse_options(parse_options, fmt, fmt)
    if (any(!spec$fields %in% names(object$schema))) {
      save_error("Partition column(s) not in the object: ", paste(setdiff(spec$fields, names(object$schema)), collapse = ", "), ".")
    }
    types <- stats::setNames(lapply(spec$fields, function(f) object$schema$GetFieldByName(f)$type), spec$fields)
    unsupported <- spec$fields[!vapply(types, portable_partition_type, NA)]
    if (length(unsupported)) {
      save_error("Partition column(s) ", paste(unsupported, collapse = ", "), " have types that cannot be ",
                 "stored portably as directory keys. Use integer, floating point, string, boolean or date32 columns.")
    }
    resolved <- list(kind = "object", object = object, format = fmt, requested = fmt, codec = character(),
                     parse = NULL, spec = list(style = if (length(spec$fields)) "hive" else "none",
                                               fields = spec$fields, types = types))
  } else {
    inp <- collect_input_files(x)
    check_fragment_names(inp$rel)
    got <- resolve_file_format(requested, inp$files)
    parse <- normalize_parse_options(parse_options, got$format, got$requested)
    if (!is.null(schema) && !got$format %in% c("parquet", "ipc", "csv", "json")) {
      save_error("`schema` cannot be declared for the table-only format '", got$format, "'.")
    }
    resolved <- list(kind = "files", inp = inp, format = got$format, requested = got$requested,
                     codec = got$codec, parse = parse, spec = spec, schema = schema)
  }

  table_only <- identical(stored_formats[[resolved$format]], "table")
  if (identical(access, "dataset") && table_only) {
    save_error(
      "Format '", resolved$format, "' can only be returned as an Arrow Table: the encoding is not a ",
      "Dataset-scannable format. Use `access = \"table\"` (or \"auto\"), or convert it to Parquet or ",
      "an IPC file first and package that."
    )
  }
  if (table_only && resolved$kind == "files" && length(resolved$inp$files) != 1L) {
    save_error("Format '", resolved$format, "' must be a single file; got ", length(resolved$inp$files), ".")
  }
  if (table_only && !identical(resolved$spec$style, "none")) {
    save_error("Partitioning is not available for the table-only format '", resolved$format, "'.")
  }
  resolved$access <- if (identical(access, "auto")) stored_formats[[resolved$format]] else access
  resolved
}

# Builds <stage>/<name>.pdarrow and verifies it. Returns the resource directory.
build_resource <- function(plan, name, stage) {
  dest <- file.path(stage, resource_dir_name(name))
  dir.create(dest)
  meta <- list(name = name, format = plan$format, access = plan$access, codec = plan$codec,
               parse_options = plan$parse)
  if (identical(plan$kind, "object")) {
    write_object_payload(plan$object, dest, plan$format, plan$spec$fields)
    rel <- list.files(file.path(dest, payload_dir), recursive = TRUE, all.files = TRUE, no.. = TRUE)
    part <- plan$spec
    types <- part$types
  } else {
    copy_payload(plan$inp$files, plan$inp$rel, dest)
    rel <- plan$inp$rel
    part <- plan$spec
    types <- NULL
  }
  staged <- file.path(dest, payload_dir, rel)

  if (identical(plan$format, "ipc_stream") || identical(plan$format, "feather1")) {
    tab <- tryCatch(
      if (identical(plan$format, "ipc_stream")) arrow::read_ipc_stream(staged, as_data_frame = FALSE) else read_ipc_file_table(staged),
      error = function(e) save_error("Could not read '", basename(staged), "' as ", plan$format, ": ", conditionMessage(e))
    )
    if (!inherits(tab, "Table")) save_error("The ", plan$format, " reader did not return an Arrow Table.")
    physical <- tab$schema
    meta$partition_style <- "none"
    meta$partition_fields <- character()
    full <- physical
  } else {
    if (identical(plan$kind, "files") && !identical(part$style, "none")) {
      part <- infer_partitioning(part, rel)
      types <- part$types
    } else if (identical(plan$kind, "files")) {
      types <- list()
    }
    user <- plan$schema
    user_physical <- if (!is.null(user)) physical_schema(user, names(types)) else NULL
    # A declared schema supplies the partition types it mentions.
    if (!is.null(user)) {
      for (f in intersect(names(types), names(user))) {
        t <- user$GetFieldByName(f)$type
        if (!portable_partition_type(t)) save_error("Declared type of partition field '", f, "' is not portable.")
        types[[f]] <- t
      }
    }
    file_schema <- if (identical(plan$format, "csv")) user_physical else NULL
    if (!is.null(file_schema)) check_csv_headers(staged, rel, plan$parse, names(file_schema))
    physical <- establish_physical_schema(staged, rel, plan$format, plan$parse, file_schema)
    if (!is.null(user_physical) && !identical(plan$format, "csv")) {
      if (!physical$Equals(user_physical, check_metadata = FALSE)) {
        save_error("The declared `schema` does not match the files (", describe_schema_diff(user_physical, physical), ").",
                   class = "projectData.arrow_schema_error")
      }
    }
    physical_names_check(physical, names(types))
    full <- combine_schema(physical, types)
    meta$partition_style <- if (length(types)) part$style else "none"
    meta$partition_fields <- names(types)
    if (identical(meta$partition_style, "output")) meta$partition_style <- "hive"
  }

  write_resource_files(dest, meta, full, make_inventory(dest))
  verify_resource(dest, name, plan$access, full)
  dest
}

# Opens the staged resource with the production code and probes it.
verify_resource <- function(dest, name, mode, expected_schema) {
  verdict <- check_resource(dest, name, mode)
  if (!isTRUE(verdict)) save_error("The staged resource failed validation: ", verdict, ".")
  stored <- read_schema_file(dest)
  if (!stored$Equals(expected_schema, check_metadata = TRUE)) {
    save_error("The schema did not survive serialization; nothing was written.")
  }
  opened <- open_resource(dest, name, mode)
  if (identical(mode, "dataset")) {
    # Serial scan: with threads, Arrow's CSV readahead can decode (and fail on)
    # blocks far past the first one, making authoring-time validation platform-dependent.
    old <- options(arrow.use_threads = FALSE)
    on.exit(options(old), add = TRUE)
    probe <- tryCatch(arrow::as_arrow_table(utils::head(opened, 1L)),
                      error = function(e) save_error("The staged Dataset cannot be scanned: ", conditionMessage(e)))
    if (!identical(names(probe), names(stored))) {
      save_error("The staged Dataset's columns differ from the recorded schema.")
    }
  } else if (!identical(names(opened), names(stored))) {
    save_error("The staged Table's columns differ from the recorded schema.")
  }
  invisible(TRUE)
}
