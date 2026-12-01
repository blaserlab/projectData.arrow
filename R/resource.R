# Layout of an owned resource, inst/extdata/<name>.pdarrow/:
#   pdarrow.dcf    marker and portable metadata (this file marks ownership)
#   schema.arrows  Arrow IPC schema bytes for the whole dataset, partition fields included
#   inventory.tsv  one row per payload file: relative path, size, md5
#   payload/       the files Arrow reads; never contains anything else

marker_name <- "projectData.arrow"
marker_version <- "1"
metadata_file <- "pdarrow.dcf"
schema_file <- "schema.arrows"
inventory_file <- "inventory.tsv"
payload_dir <- "payload"
resource_suffix <- ".pdarrow"

# Stored formats. table_only formats can never be returned as a Dataset.
stored_formats <- c(
  parquet = "dataset", ipc = "dataset", csv = "dataset", json = "dataset",
  feather1 = "table", ipc_stream = "table"
)

loader_ids <- c(dataset = "projectData.arrow::dataset", table = "projectData.arrow::table")
recorded_classes <- c(dataset = "Dataset", table = "Table")

resource_dir_name <- function(name) paste0(name, resource_suffix)

# ---- metadata -----------------------------------------------------------

encode_parse_options <- function(opts) {
  if (is.null(opts)) return(NA_character_)
  paste0(
    "delimiter=", utf8ToInt(opts$delimiter),
    ";quote=", if (is.na(opts$quote)) "none" else utf8ToInt(opts$quote),
    ";header=", if (isTRUE(opts$header)) "true" else "false",
    ";skip_rows=", opts$skip_rows
  )
}

decode_parse_options <- function(x) {
  if (is.na(x) || !nzchar(x)) return(NULL)
  parts <- strsplit(strsplit(x, ";", fixed = TRUE)[[1L]], "=", fixed = TRUE)
  kv <- stats::setNames(vapply(parts, function(p) if (length(p) == 2L) p[[2L]] else NA_character_, ""),
                        vapply(parts, `[[`, "", 1L))
  need <- c("delimiter", "quote", "header", "skip_rows")
  if (!setequal(names(kv), need) || anyNA(kv)) stop("malformed ParseOptions", call. = FALSE)
  code <- function(v) {
    n <- suppressWarnings(as.integer(v))
    if (is.na(n) || n < 1L || n > 0x10FFFF) stop("malformed ParseOptions", call. = FALSE)
    intToUtf8(n)
  }
  skip <- suppressWarnings(as.integer(kv[["skip_rows"]]))
  if (is.na(skip) || skip < 0L || !kv[["header"]] %in% c("true", "false")) {
    stop("malformed ParseOptions", call. = FALSE)
  }
  list(
    delimiter = code(kv[["delimiter"]]),
    quote = if (identical(kv[["quote"]], "none")) NA_character_ else code(kv[["quote"]]),
    header = identical(kv[["header"]], "true"),
    skip_rows = skip
  )
}

write_resource_files <- function(dir, meta, schema, inventory) {
  fields <- c(
    Marker = marker_name, MarkerVersion = marker_version, Name = meta$name,
    Format = meta$format, Access = meta$access, SchemaFile = schema_file,
    Partitioning = meta$partition_style,
    PartitionFields = if (length(meta$partition_fields)) paste(meta$partition_fields, collapse = ",") else NA_character_,
    ParseOptions = encode_parse_options(meta$parse_options),
    Codec = if (length(meta$codec)) paste(meta$codec, collapse = ",") else NA_character_,
    AuthoredWith = paste0("arrow ", utils::packageVersion("arrow"))
  )
  fields <- fields[!is.na(fields)]
  write.dcf(as.data.frame(as.list(fields), stringsAsFactors = FALSE, check.names = FALSE),
            file.path(dir, metadata_file))
  writeBin(schema$serialize(), file.path(dir, schema_file))
  utils::write.table(inventory, file.path(dir, inventory_file), sep = "\t", quote = FALSE,
                     row.names = FALSE)
  invisible(dir)
}

read_schema_file <- function(dir) {
  path <- file.path(dir, schema_file)
  arrow::read_schema(readBin(path, "raw", file.size(path)))
}

# Parses the small metadata files. Returns list(meta, inventory) or list(problem).
read_resource <- function(dir) {
  fail <- function(...) list(problem = paste0(...))
  f <- file.path(dir, metadata_file)
  if (!file.exists(f)) return(fail("it has no ", metadata_file, " marker"))
  m <- tryCatch(read.dcf(f), error = function(e) NULL)
  if (is.null(m) || nrow(m) != 1L) return(fail(metadata_file, " is not a single DCF record"))
  get <- function(field) if (field %in% colnames(m) && !is.na(m[1L, field])) unname(m[1L, field]) else NA_character_
  if (!identical(get("Marker"), marker_name)) return(fail(metadata_file, " is not a ", marker_name, " marker"))
  if (!identical(get("MarkerVersion"), marker_version)) {
    return(fail("unsupported marker version '", get("MarkerVersion"), "' (supported: ", marker_version, ")"))
  }
  format <- get("Format")
  access <- get("Access")
  if (!format %in% names(stored_formats)) return(fail("unknown Format '", format, "'"))
  if (!access %in% c("dataset", "table")) return(fail("unknown Access '", access, "'"))
  if (identical(access, "dataset") && identical(stored_formats[[format]], "table")) {
    return(fail("Access 'dataset' is impossible for the table-only format '", format, "'"))
  }
  style <- get("Partitioning")
  fields <- if (is.na(get("PartitionFields"))) character() else strsplit(get("PartitionFields"), ",", fixed = TRUE)[[1L]]
  if (!style %in% c("none", "hive", "directory") || (identical(style, "none") != !length(fields))) {
    return(fail("inconsistent Partitioning / PartitionFields"))
  }
  parse <- tryCatch(decode_parse_options(get("ParseOptions")), error = function(e) "bad")
  if (identical(parse, "bad")) return(fail("malformed ParseOptions"))
  if (format == "csv" && is.null(parse)) return(fail("a csv resource needs ParseOptions"))
  if (!identical(get("SchemaFile"), schema_file)) return(fail("unexpected SchemaFile"))
  inv_file <- file.path(dir, inventory_file)
  if (!file.exists(inv_file)) return(fail("it has no ", inventory_file))
  inv <- tryCatch(
    utils::read.delim(inv_file, quote = "", comment.char = "", stringsAsFactors = FALSE,
                      colClasses = c("character", "numeric", "character"), check.names = FALSE),
    error = function(e) NULL
  )
  if (is.null(inv) || !identical(names(inv), c("path", "bytes", "md5")) || !nrow(inv)) {
    return(fail(inventory_file, " is unreadable or empty"))
  }
  codec <- if (is.na(get("Codec"))) character() else strsplit(get("Codec"), ",", fixed = TRUE)[[1L]]
  list(
    meta = list(
      name = get("Name"), format = format, access = access, partition_style = style,
      partition_fields = fields, parse_options = parse, codec = codec
    ),
    inventory = inv
  )
}

# ---- cheap validation (metadata and file names only; never opens a reader) ----

check_resource <- function(dir, name, mode = NULL) {
  if (is_symlink(dir)) return("the resource directory is a symbolic link")
  if (!dir.exists(dir)) return("the resource directory does not exist")
  real <- real_path(dir)
  r <- read_resource(dir)
  if (!is.null(r$problem)) return(r$problem)
  meta <- r$meta
  inv <- r$inventory
  if (!identical(meta$name, name)) {
    return(paste0("the marker names resource '", meta$name, "', not '", name, "'"))
  }
  if (!is.null(mode) && !identical(meta$access, mode)) {
    return(paste0("the resource was authored with access = '", meta$access, "'; it must be ",
                  "retrieved through the ", loader_ids[[meta$access]], " loader"))
  }
  tree <- list_tree(dir)
  odd <- tree[tree$kind %in% c("symlink", "other"), "path"]
  if (length(odd)) {
    return(paste0("it contains symbolic links or special files (", paste(utils::head(odd, 3L), collapse = ", "), ")"))
  }
  top <- unique(sub("/.*$", "", tree$path))
  stray <- setdiff(top, c(metadata_file, schema_file, inventory_file, payload_dir))
  if (length(stray)) return(paste0("it contains unexpected entries (", paste(stray, collapse = ", "), ")"))
  if (!file.exists(file.path(dir, schema_file))) return("it has no schema file")
  if (!all(is_plain_relative(inv$path)) || !all(startsWith(inv$path, paste0(payload_dir, "/")))) {
    return("the file inventory holds a path that is not a plain relative path under payload/")
  }
  if (anyDuplicated(inv$path)) return("the file inventory lists a path twice")
  full <- file.path(dir, inv$path)
  if (!all(is_inside(full, real))) return("a payload path resolves outside the resource directory")
  missing <- inv$path[!file.exists(full)]
  if (length(missing)) return(paste0("missing payload file(s): ", paste(utils::head(missing, 3L), collapse = ", ")))
  sizes <- file.size(full)
  if (any(sizes != inv$bytes)) {
    return(paste0("payload file(s) differ in size from the inventory: ",
                  paste(utils::head(inv$path[sizes != inv$bytes], 3L), collapse = ", ")))
  }
  on_disk <- tree$path[tree$kind == "file" & startsWith(tree$path, paste0(payload_dir, "/"))]
  extra <- setdiff(on_disk, inv$path)
  if (length(extra)) return(paste0("unexpected payload file(s): ", paste(utils::head(extra, 3L), collapse = ", ")))
  if (stored_formats[[meta$format]] == "table" && nrow(inv) != 1L) {
    return(paste0("the '", meta$format, "' format must be a single file"))
  }
  TRUE
}

# Explicit audit: recompute the md5 sums recorded at authoring time.
audit_resource <- function(dir) {
  r <- read_resource(dir)
  if (!is.null(r$problem)) abort_pdarrow("Cannot audit: ", r$problem)
  now <- unname(tools::md5sum(file.path(dir, r$inventory$path)))
  r$inventory$path[!is.na(now) & now != r$inventory$md5 | is.na(now)]
}

# ---- opening -----------------------------------------------------------

codec_names <- c(gz = "gzip", bz2 = "bz2", zst = "zstd", lz4 = "lz4_frame")

check_codecs <- function(codecs, name, format) {
  for (ext in codecs) {
    codec <- codec_names[[ext]]
    if (is.null(codec) || !isTRUE(tryCatch(arrow::codec_is_available(codec), error = function(e) FALSE))) {
      abort_pdarrow(
        "Resource '", name, "' (", format, ") needs the '", ext, "' codec, which this Arrow build ",
        "does not provide. Install an Arrow build with ", codec, " support, or re-author the ",
        "resource from uncompressed input.",
        class = "projectData.arrow_codec_unavailable"
      )
    }
  }
}

csv_format <- function(opts, file_schema = NULL) {
  parse <- arrow::csv_parse_options(
    delimiter = opts$delimiter,
    quoting = !is.na(opts$quote),
    quote_char = if (is.na(opts$quote)) "\"" else opts$quote
  )
  if (is.null(file_schema)) {
    read <- if (opts$header) {
      arrow::csv_read_options(skip_rows = opts$skip_rows)
    } else {
      arrow::csv_read_options(skip_rows = opts$skip_rows, autogenerate_column_names = TRUE)
    }
    convert <- arrow::csv_convert_options(null_values = c("", "NA"), strings_can_be_null = TRUE)
  } else {
    read <- arrow::csv_read_options(
      skip_rows = opts$skip_rows + as.integer(opts$header),
      column_names = names(file_schema)
    )
    convert <- arrow::csv_convert_options(
      null_values = c("", "NA"), strings_can_be_null = TRUE, col_types = file_schema
    )
  }
  arrow::CsvFileFormat$create(
    parse_options = parse, read_options = read, convert_options = convert, schema = file_schema
  )
}

file_format <- function(format, parse_options = NULL, file_schema = NULL) {
  switch(
    format,
    parquet = arrow::ParquetFileFormat$create(),
    ipc = arrow::FileFormat$create("ipc"),
    csv = csv_format(parse_options, file_schema),
    json = arrow::JsonFileFormat$create(),
    abort_pdarrow("No Dataset reader for format '", format, "'.")
  )
}

partitioning_for <- function(meta, schema) {
  if (identical(meta$partition_style, "none")) return(NULL)
  types <- stats::setNames(lapply(meta$partition_fields, function(f) schema$GetFieldByName(f)$type),
                           meta$partition_fields)
  if (identical(meta$partition_style, "hive")) {
    do.call(arrow::hive_partition, types)
  } else {
    arrow::DirectoryPartitioning$create(do.call(arrow::schema, types))
  }
}

physical_schema <- function(schema, partition_fields) {
  keep <- setdiff(names(schema), partition_fields)
  out <- do.call(arrow::schema, lapply(keep, function(f) schema$GetFieldByName(f)))
  out
}

# A Dataset over exactly the inventoried payload. Partition parsing is relative to
# the payload directory, so the install path never influences partition values.
build_dataset <- function(dir, meta, schema) {
  payload <- real_path(file.path(dir, payload_dir))
  fmt <- file_format(meta$format, meta$parse_options,
                     if (identical(meta$format, "csv")) physical_schema(schema, meta$partition_fields))
  factory <- arrow::FileSystemDatasetFactory$create(
    arrow::LocalFileSystem$create(),
    selector = arrow::FileSelector$create(payload, recursive = TRUE),
    format = fmt,
    partitioning = partitioning_for(meta, schema)
  )
  factory$Finish(schema = schema)
}

materialize_table <- function(dir, meta, schema) {
  file <- real_path(file.path(dir, payload_dir, basename_of_single(dir)))
  switch(
    meta$format,
    feather1 = read_ipc_file_table(file),
    ipc_stream = arrow::read_ipc_stream(file, as_data_frame = FALSE),
    arrow::as_arrow_table(build_dataset(dir, meta, schema))
  )
}

read_ipc_file_table <- function(file) {
  reader <- if ("read_ipc_file" %in% getNamespaceExports("arrow")) arrow::read_ipc_file else arrow::read_feather
  reader(file, as_data_frame = FALSE)
}

basename_of_single <- function(dir) {
  inv <- read_resource(dir)$inventory
  sub(paste0("^", payload_dir, "/"), "", inv$path[[1L]])
}

open_resource <- function(dir, name, mode, call = NULL) {
  verdict <- check_resource(dir, name, mode)
  if (!isTRUE(verdict)) {
    abort_pdarrow("Resource '", name, "' cannot be opened: ", verdict, ".",
                  class = "projectData.arrow_open_error", call = call)
  }
  r <- read_resource(dir)
  meta <- r$meta
  check_codecs(meta$codec, name, meta$format)
  schema <- read_schema_file(dir)
  out <- if (identical(mode, "dataset")) {
    build_dataset(dir, meta, schema)
  } else {
    tryCatch(
      materialize_table(dir, meta, schema),
      error = function(e) {
        abort_pdarrow("Resource '", name, "' (", meta$format, ") could not be read into an Arrow Table. ",
                      "Corrupt payload bytes surface here, at first access: ", conditionMessage(e),
                      class = "projectData.arrow_read_error")
      }
    )
  }
  expected <- if (identical(mode, "dataset")) "Dataset" else "Table"
  if (!inherits(out, expected)) {
    abort_pdarrow("Resource '", name, "' produced ", class(out)[[1L]], ", not the recorded ", expected, ".")
  }
  out
}
