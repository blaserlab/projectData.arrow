# Input classification, format detection and option normalization for authoring.

save_error <- function(..., class = NULL) {
  abort_pdarrow(..., class = c(class, "projectData.arrow_save_error"))
}

read_magic <- function(path) {
  size <- file.size(path)
  con <- file(path, "rb")
  on.exit(close(con))
  head <- readBin(con, "raw", 8L)
  tail <- raw()
  if (size >= 6) {
    seek(con, size - 6)
    tail <- readBin(con, "raw", 6L)
  }
  list(head = head, tail = tail)
}

raw_is <- function(x, text) {
  want <- charToRaw(text)
  length(x) >= length(want) && identical(x[seq_along(want)], want)
}

# Binary formats are identified by their magic bytes, which is unambiguous for
# Parquet, Feather v1, IPC files (Feather v2) and IPC streams.
sniff_binary_format <- function(path) {
  if (file.size(path) < 4) return(NA_character_)
  m <- read_magic(path)
  tail_is <- function(text) {
    want <- charToRaw(text)
    length(m$tail) >= length(want) && identical(utils::tail(m$tail, length(want)), want)
  }
  if (raw_is(m$head, "PAR1") && tail_is("PAR1")) return("parquet")
  if (raw_is(m$head, "FEA1") && tail_is("FEA1")) return("feather1")
  if (raw_is(m$head, "ARROW1") && tail_is("ARROW1")) return("ipc")
  if (identical(m$head[1:4], as.raw(c(0xff, 0xff, 0xff, 0xff)))) return("ipc_stream")
  NA_character_
}

compression_ext <- c("gz", "bz2", "zst", "lz4")

# Returns list(format, codec, delimiter) from the file name for text formats.
sniff_text_format <- function(path) {
  parts <- strsplit(tolower(basename(path)), ".", fixed = TRUE)[[1L]]
  codec <- NA_character_
  if (length(parts) > 2L && parts[[length(parts)]] %in% compression_ext) {
    codec <- parts[[length(parts)]]
    parts <- parts[-length(parts)]
  }
  ext <- if (length(parts) > 1L) parts[[length(parts)]] else ""
  format <- switch(ext, csv = "csv", tsv = , tab = "tsv", json = , ndjson = , jsonl = "json", NA_character_)
  list(format = format, codec = codec)
}

# Accepts the documented names and returns the canonical resource format, or
# "tsv"/"delimited" as the user-facing spellings of csv with a delimiter.
canonical_format <- function(format) {
  if (is.null(format)) return(NULL)
  if (!is_string(format)) save_error("`format` must be NULL or a single string.")
  switch(
    tolower(format),
    parquet = "parquet",
    ipc = , arrow = , feather2 = "ipc",
    feather = "feather",
    feather1 = "feather1",
    ipc_stream = , arrows = "ipc_stream",
    csv = "csv", tsv = "tsv", delimited = "delimited", text = "delimited",
    json = , ndjson = , jsonl = "json",
    save_error(
      "Unsupported `format` '", format, "'. Use one of: parquet, ipc, feather, feather1, ",
      "ipc_stream, csv, tsv, delimited, ndjson."
    )
  )
}

# ---- parser options ----------------------------------------------------

normalize_parse_options <- function(parse_options, format, requested) {
  if (!is.list(parse_options) || (length(parse_options) && is.null(names(parse_options))) ||
      anyDuplicated(names(parse_options))) {
    save_error("`parse_options` must be a named list.")
  }
  allowed <- if (identical(format, "csv")) c("delimiter", "quote", "header", "skip_rows") else character()
  unused <- setdiff(names(parse_options), allowed)
  if (length(unused)) {
    save_error(
      "Unused `parse_options` for format '", format, "': ", paste(unused, collapse = ", "),
      if (length(allowed)) paste0(". Supported: ", paste(allowed, collapse = ", "), ".")
      else ". This format has no parser settings."
    )
  }
  if (!identical(format, "csv")) return(NULL)
  default_delim <- switch(requested, csv = ",", tsv = "\t", NULL)
  delim <- parse_options$delimiter %||% default_delim
  if (is.null(delim)) save_error("Delimited text needs an explicit `parse_options$delimiter`.")
  one_char <- function(x) is.character(x) && length(x) == 1L && !is.na(x) && nchar(x) == 1L
  if (!one_char(delim) || delim %in% c("\n", "\r")) {
    save_error("`parse_options$delimiter` must be a single character other than a line break.")
  }
  quote <- if ("quote" %in% names(parse_options)) parse_options$quote else "\""
  if (!(is.na(quote) && length(quote) == 1L) && !one_char(quote)) {
    save_error("`parse_options$quote` must be a single character, or NA for no quoting.")
  }
  if (!is.na(quote) && identical(quote, delim)) save_error("`delimiter` and `quote` must differ.")
  header <- parse_options$header %||% TRUE
  if (!is_flag(header)) save_error("`parse_options$header` must be TRUE or FALSE.")
  skip <- parse_options$skip_rows %||% 0L
  if (!is.numeric(skip) || length(skip) != 1L || is.na(skip) || skip < 0 || skip != round(skip)) {
    save_error("`parse_options$skip_rows` must be a non-negative whole number.")
  }
  list(delimiter = delim, quote = as.character(quote), header = header, skip_rows = as.integer(skip))
}

# ---- partitioning -------------------------------------------------------

partition_type_names <- c(
  int8 = "int8", int16 = "int16", int32 = "int32", int64 = "int64",
  uint8 = "uint8", uint16 = "uint16", uint32 = "uint32", uint64 = "uint64",
  float32 = "float", float = "float", float64 = "double", double = "double",
  string = "string", utf8 = "string", bool = "bool", boolean = "bool", date32 = "date32[day]"
)

partition_datatype <- function(type_name) {
  canonical <- partition_type_names[[tolower(type_name)]]
  if (is.null(canonical)) {
    save_error("Unsupported partition type '", type_name, "'. Use one of: ",
               paste(unique(names(partition_type_names)), collapse = ", "), ".")
  }
  switch(
    canonical,
    int8 = arrow::int8(), int16 = arrow::int16(), int32 = arrow::int32(), int64 = arrow::int64(),
    uint8 = arrow::uint8(), uint16 = arrow::uint16(), uint32 = arrow::uint32(), uint64 = arrow::uint64(),
    float = arrow::float32(), double = arrow::float64(), string = arrow::utf8(),
    bool = arrow::boolean(), `date32[day]` = arrow::date32()
  )
}

portable_partition_type <- function(type) type$ToString() %in% unname(partition_type_names)

# Returns list(style, fields, types): types is NA where inference from the data is wanted.
normalize_partitioning <- function(partitioning, is_object) {
  none <- list(style = "none", fields = character(), types = character())
  if (is.null(partitioning)) return(none)
  hive_marker <- is.character(partitioning) && length(partitioning) == 1L && is.null(names(partitioning)) &&
    identical(partitioning, "hive")
  hive_list <- is.list(partitioning) && identical(names(partitioning), "hive")
  if (hive_marker || hive_list) {
    if (is_object) {
      save_error(
        "`partitioning = \"hive\"` describes partition keys that already exist in a file layout. ",
        "For an in-memory data.frame, Table or Dataset, name the columns to partition the new ",
        "output by, for example `partitioning = \"charge\"`. Nothing is repartitioned silently."
      )
    }
    fields <- if (hive_list) partitioning$hive else NULL
    if (is.null(fields)) return(list(style = "hive", fields = NULL, types = NULL))
    if (!is.character(fields) || is.null(names(fields)) || anyNA(fields)) {
      save_error("`partitioning = list(hive = )` needs a named character vector of field = type.")
    }
    return(list(style = "hive", fields = names(fields), types = unname(fields)))
  }
  if (!is.character(partitioning) || anyNA(partitioning) || !length(partitioning)) {
    save_error("`partitioning` must be NULL, \"hive\", list(hive = c(field = \"type\")), or a ",
               "character vector of field names.")
  }
  fields <- if (is.null(names(partitioning))) partitioning else names(partitioning)
  types <- if (is.null(names(partitioning))) rep(NA_character_, length(fields)) else unname(partitioning)
  if (anyDuplicated(fields) || any(!nzchar(fields)) || any(grepl("[,/\t\n]", fields))) {
    save_error("Partition field names must be unique, non-empty and free of commas, slashes and tabs.")
  }
  if (is_object && !all(is.na(types))) {
    save_error("For an object, partition columns take their types from the data; name the columns only.")
  }
  list(style = if (is_object) "output" else "directory", fields = fields, types = types)
}

infer_value_type <- function(values) {
  if (all(grepl("^-?[0-9]+$", values))) {
    big <- suppressWarnings(max(abs(as.numeric(values))))
    if (is.finite(big) && big < 2^31) arrow::int32() else arrow::int64()
  } else {
    arrow::utf8()
  }
}

# Reads partition keys out of payload-relative fragment paths.
infer_partitioning <- function(spec, rel_paths) {
  dirs <- lapply(strsplit(dirname(rel_paths), "/", fixed = TRUE), function(p) setdiff(p, "."))
  decode <- function(x) utils::URLdecode(x)
  if (identical(spec$style, "hive")) {
    keys <- lapply(dirs, function(p) sub("=.*$", "", p))
    plain <- vapply(dirs, function(p) length(p) > 0L && all(grepl("^[^=/]+=.+$", p)), NA)
    if (!all(plain)) {
      save_error("`partitioning = \"hive\"` needs every fragment under key=value directories; ",
                 "fragment(s) without them: ", paste(utils::head(rel_paths[!plain], 3L), collapse = ", "), ".")
    }
    if (length(unique(lapply(keys, identity))) != 1L) {
      save_error("Hive fragments do not share one ordered set of partition keys.")
    }
    fields <- keys[[1L]]
    values <- lapply(seq_along(fields), function(i) decode(vapply(dirs, function(p) sub("^[^=]*=", "", p[[i]]), "")))
  } else {
    fields <- spec$fields
    depth <- lengths(dirs)
    if (any(depth != length(fields))) {
      save_error("Directory partitioning with ", length(fields), " field(s) needs fragments exactly that ",
                 "many directories deep; offending fragment(s): ",
                 paste(utils::head(rel_paths[depth != length(fields)], 3L), collapse = ", "), ".")
    }
    values <- lapply(seq_along(fields), function(i) decode(vapply(dirs, `[[`, "", i)))
  }
  if (!is.null(spec$fields) && identical(spec$style, "hive") && !setequal(spec$fields, fields)) {
    save_error("Declared hive fields (", paste(spec$fields, collapse = ", "), ") do not match the keys in ",
               "the directory layout (", paste(fields, collapse = ", "), ").")
  }
  types <- lapply(seq_along(fields), function(i) {
    declared <- if (!is.null(spec$fields)) spec$types[match(fields[[i]], spec$fields)] else NA_character_
    if (is.na(declared)) infer_value_type(values[[i]]) else partition_datatype(declared)
  })
  list(style = spec$style, fields = fields, types = stats::setNames(types, fields))
}
