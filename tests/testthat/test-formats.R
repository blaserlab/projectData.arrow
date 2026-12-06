# One small deterministic fixture per row of the format and access matrix.

df <- fixture_df()

write_inputs <- function(dir) {
  p <- function(f) file.path(dir, f)
  arrow::write_parquet(df, p("data.parquet"))
  arrow::write_ipc_file(df, p("data.arrow"))
  suppressWarnings(arrow::write_feather(df, p("v1.feather"), version = 1))
  suppressWarnings(arrow::write_feather(df, p("v2.feather"), version = 2))
  arrow::write_ipc_stream(df, p("data.arrows"))
  writeLines(c("id|charge|source_file|score|peptide",
               "1|2|a|1.5|AK", "2|2|a|2|BK", "3|3|b|NA|", "4|3|c|4|DK", "5|4|c|5.25|EK", "6|2|b|6|FK"),
             p("pipe.txt"))
  utils::write.csv(df, p("comma.csv"), row.names = FALSE, na = "")
  utils::write.table(df, p("tabs.tsv"), sep = "\t", row.names = FALSE, na = "", quote = FALSE)
  writeLines(c('{"id":1,"v":"x"}', '{"id":2,"v":null}', '{"id":3,"v":"z"}'), p("recs.ndjson"))
  dir
}

test_that("Parquet files and Hive directories return Datasets with column and partition pruning", {
  inputs <- write_inputs(withr::local_tempdir())
  pkg <- new_pkg()
  res <- save_quiet(file.path(inputs, "data.parquet"), "flat", package_dir = pkg)
  expect_equal(c(res$format, res$access), c("parquet", "dataset"))
  ds <- open_saved(pkg, "flat")
  expect_s3_class(ds, "Dataset")
  expect_same_rows(ds, df, "id")
  expect_equal(unname(vapply(ds$schema$fields, function(f) f$type$ToString(), "")),
               c("int32", "int32", "string", "double", "string"))

  hive <- file.path(withr::local_tempdir(), "psms")
  arrow::write_dataset(df, hive, partitioning = "charge", format = "parquet")
  res <- save_quiet(hive, "hived", package_dir = pkg, format = "parquet", partitioning = "hive")
  ds <- open_saved(pkg, "hived")
  expect_s3_class(ds, "Dataset")
  expect_true("charge" %in% names(ds))
  # Partition keys are absent from the physical files.
  frag <- list.files(file.path(res_dir(pkg, "hived"), "payload"), "parquet$", recursive = TRUE, full.names = TRUE)[[1L]]
  expect_false("charge" %in% names(arrow::read_parquet(frag, as_data_frame = FALSE)))
  got <- ds |> dplyr::filter(charge == 2L) |> dplyr::select(id, charge) |> dplyr::collect()
  expect_equal(sort(got$id), c(1L, 2L, 6L))
  counts <- ds |> dplyr::count(source_file, sort = TRUE) |> dplyr::collect()
  expect_equal(sum(counts$n), nrow(df))
  expect_same_rows(ds, df[, c("id", "source_file", "score", "peptide", "charge")], "id")
})

test_that("IPC files and both Feather versions are told apart by their contents", {
  inputs <- write_inputs(withr::local_tempdir())
  pkg <- new_pkg()
  r1 <- save_quiet(file.path(inputs, "data.arrow"), "ipcfile", package_dir = pkg)
  r2 <- save_quiet(file.path(inputs, "v2.feather"), "feather2", package_dir = pkg, format = "feather")
  r3 <- save_quiet(file.path(inputs, "v1.feather"), "feather1", package_dir = pkg)
  expect_equal(c(r1$format, r2$format, r3$format), c("ipc", "ipc", "feather1"))
  expect_equal(c(r1$access, r2$access, r3$access), c("dataset", "dataset", "table"))
  expect_s3_class(open_saved(pkg, "ipcfile"), "Dataset")
  expect_same_rows(open_saved(pkg, "ipcfile"), df, "id")
  expect_same_rows(open_saved(pkg, "feather2"), df, "id")
  expect_s3_class(open_saved(pkg, "feather1"), "Table")
  expect_same_rows(open_saved(pkg, "feather1"), df, "id")
  expect_error(save_quiet(file.path(inputs, "v1.feather"), "bad", package_dir = pkg, format = "ipc"), "does not match")
  expect_error(save_quiet(file.path(inputs, "data.arrow"), "bad", package_dir = pkg, format = "feather1"), "does not match")
})

test_that("an IPC stream is a Table, never a Dataset, and the refusal happens before any write", {
  inputs <- write_inputs(withr::local_tempdir())
  pkg <- new_pkg()
  before <- fingerprint(pkg)
  expect_error(
    save_quiet(file.path(inputs, "data.arrows"), "s", package_dir = pkg, access = "dataset"),
    "can only be returned as an Arrow Table"
  )
  expect_equal(fingerprint(pkg), before)
  res <- save_quiet(file.path(inputs, "data.arrows"), "s", package_dir = pkg)
  expect_equal(c(res$format, res$access), c("ipc_stream", "table"))
  tab <- open_saved(pkg, "s")
  expect_s3_class(tab, "Table")
  expect_same_rows(tab, df, "id")
  expect_error(save_quiet(file.path(inputs, "data.arrows"), "s2", package_dir = pkg, format = "ipc"), "does not match")
  expect_equal(list.files(file.path(pkg, "inst", "extdata")), "s.pdarrow")
})

test_that("custom-delimiter text, TSV and compressed text carry explicit parser settings and schemas", {
  inputs <- write_inputs(withr::local_tempdir())
  pkg <- new_pkg()
  expect_error(save_quiet(file.path(inputs, "pipe.txt"), "p", package_dir = pkg), "Cannot infer the format")
  expect_error(save_quiet(file.path(inputs, "pipe.txt"), "p", package_dir = pkg, format = "delimited"), "explicit")
  expect_error(
    save_quiet(file.path(inputs, "pipe.txt"), "p", package_dir = pkg, format = "delimited",
               parse_options = list(delimiter = "|", compression = "gzip")),
    "Unused `parse_options`"
  )
  save_quiet(file.path(inputs, "pipe.txt"), "piped", package_dir = pkg, format = "delimited",
             parse_options = list(delimiter = "|"))
  ds <- open_saved(pkg, "piped")
  expect_s3_class(ds, "Dataset")
  expect_same_rows(ds, df, "id")
  expect_equal(ds$schema$GetFieldByName("score")$type$ToString(), "double")
  expect_equal(ds$schema$GetFieldByName("id")$type$ToString(), "int64")

  save_quiet(file.path(inputs, "tabs.tsv"), "tabbed", package_dir = pkg)
  expect_same_rows(open_saved(pkg, "tabbed"), df, "id")
  save_quiet(file.path(inputs, "comma.csv"), "comma", package_dir = pkg,
             schema = arrow::schema(id = arrow::int32(), charge = arrow::int32(), source_file = arrow::utf8(),
                                    score = arrow::float64(), peptide = arrow::utf8()))
  got <- open_saved(pkg, "comma")
  expect_same_rows(got, df, "id")
  expect_equal(got$schema$GetFieldByName("id")$type$ToString(), "int32")

  skip_if_not(arrow::codec_is_available("gzip"))
  gz <- file.path(inputs, "comma.csv.gz")
  con <- gzfile(gz, "w")
  writeLines(readLines(file.path(inputs, "comma.csv")), con)
  close(con)
  res <- save_quiet(gz, "zipped", package_dir = pkg)
  expect_equal(projectData.arrow:::read_resource(res_dir(pkg, "zipped"))$meta$codec, "gz")
  expect_same_rows(open_saved(pkg, "zipped"), df, "id")
})

test_that("headerless, quoted and skipped-row text is read with the recorded settings", {
  dir <- withr::local_tempdir()
  f <- file.path(dir, "odd.csv")
  writeLines(c("junk line", "1;'x;y';2.5", "2;'z';NA"), f)
  pkg <- new_pkg()
  sch <- arrow::schema(a = arrow::int32(), b = arrow::utf8(), c = arrow::float64())
  save_quiet(f, "odd", package_dir = pkg, schema = sch,
             parse_options = list(delimiter = ";", quote = "'", header = FALSE, skip_rows = 1L))
  got <- collect_any(open_saved(pkg, "odd"))
  expect_equal(got$b, c("x;y", "z"))
  expect_equal(got$c, c(2.5, NA))
})

test_that("newline-delimited JSON is a Dataset and a top-level array is rejected", {
  inputs <- write_inputs(withr::local_tempdir())
  pkg <- new_pkg()
  expect_equal(save_quiet(file.path(inputs, "recs.ndjson"), "recs", package_dir = pkg)$format, "json")
  ds <- open_saved(pkg, "recs")
  expect_s3_class(ds, "Dataset")
  expect_same_rows(ds, data.frame(id = 1:3, v = c("x", NA, "z")), "id")
  arr <- file.path(inputs, "array.json")
  writeLines('[{"id": 1}]', arr)
  expect_error(save_quiet(arr, "arr", package_dir = pkg), "top-level array")
  expect_error(save_quiet(file.path(inputs, "recs.ndjson"), "rj", package_dir = pkg, parse_options = list(delimiter = ",")),
               "no parser settings")
})

test_that("access = 'table' materializes any supported resource as a native Table", {
  inputs <- write_inputs(withr::local_tempdir())
  pkg <- new_pkg()
  res <- save_quiet(file.path(inputs, "data.parquet"), "tbl", package_dir = pkg, access = "table")
  expect_equal(res$access, "table")
  tab <- open_saved(pkg, "tbl")
  expect_s3_class(tab, "Table")
  expect_same_rows(tab, df, "id")
  hive <- file.path(withr::local_tempdir(), "h")
  arrow::write_dataset(df, hive, partitioning = "charge")
  save_quiet(hive, "tblhive", package_dir = pkg, partitioning = "hive", access = "table")
  expect_s3_class(open_saved(pkg, "tblhive"), "Table")
  expect_true("charge" %in% names(open_saved(pkg, "tblhive")))
})

test_that("empty typed tables keep their schema in every writable format", {
  pkg <- new_pkg()
  empty <- arrow::arrow_table(id = arrow::Array$create(integer(0)), v = arrow::Array$create(character(0)))
  for (fmt in c("parquet", "ipc")) {
    save_quiet(empty, paste0("empty_", fmt), package_dir = pkg, format = fmt)
    got <- open_saved(pkg, paste0("empty_", fmt))
    expect_equal(nrow(collect_any(got)), 0L)
    expect_equal(got$schema$ToString(), empty$schema$ToString())
  }
  save_quiet(data.frame(id = integer(), v = character()), "empty_df", package_dir = pkg)
  expect_equal(names(open_saved(pkg, "empty_df")), c("id", "v"))
  expect_error(save_quiet(empty, "e2", package_dir = pkg, partitioning = "id"), "no rows")
})

test_that("multi-fragment directories, directory partitioning and declared partition types work", {
  dir <- withr::local_tempdir()
  for (ch in 2:3) {
    d <- file.path(dir, ch)
    dir.create(d)
    arrow::write_parquet(df[df$charge == ch, c("id", "source_file")], file.path(d, "part.parquet"))
  }
  pkg <- new_pkg()
  save_quiet(dir, "dirpart", package_dir = pkg, partitioning = c(charge = "int16"))
  ds <- open_saved(pkg, "dirpart")
  expect_equal(ds$schema$GetFieldByName("charge")$type$ToString(), "int16")
  expect_equal(sort(collect_any(dplyr::filter(ds, charge == 3L))$id), c(3L, 4L))
  save_quiet(dir, "dirpart2", package_dir = pkg, partitioning = "charge")
  expect_equal(open_saved(pkg, "dirpart2")$schema$GetFieldByName("charge")$type$ToString(), "int32")
  expect_error(save_quiet(dir, "dirpart3", package_dir = pkg, partitioning = c("a", "b")), "directories deep")
  flat <- file.path(withr::local_tempdir(), "flat")
  dir.create(flat)
  arrow::write_parquet(df[1:3, ], file.path(flat, "p1.parquet"))
  arrow::write_parquet(df[4:6, ], file.path(flat, "p2.parquet"))
  save_quiet(flat, "multi", package_dir = pkg)
  expect_same_rows(open_saved(pkg, "multi"), df, "id")
  expect_equal(nrow(projectData.arrow:::read_resource(res_dir(pkg, "multi"))$inventory), 2L)
})

test_that("directory partitioning keeps repeated path components as separate levels", {
  dir <- withr::local_tempdir()
  for (p in list(c("2026", "2026", 1L), c("2026", "2025", 2L))) {
    d <- file.path(dir, p[[1L]], p[[2L]])
    dir.create(d, recursive = TRUE)
    arrow::write_parquet(data.frame(row_id = as.integer(p[[3L]])), file.path(d, "part.parquet"))
  }
  pkg <- new_pkg()
  save_quiet(dir, "years", package_dir = pkg, partitioning = c("collection_year", "analysis_year"))
  ds <- open_saved(pkg, "years")
  expect_s3_class(ds, "Dataset")
  got <- dplyr::collect(dplyr::arrange(ds, row_id))
  expect_equal(got$row_id, 1:2)
  expect_equal(as.integer(got$collection_year), c(2026L, 2026L))
  expect_equal(as.integer(got$analysis_year), c(2026L, 2025L))
})

test_that("schema drift outside the first fragment and key/column conflicts are rejected", {
  dir <- withr::local_tempdir()
  arrow::write_parquet(df[1:3, c("id", "score")], file.path(dir, "p1.parquet"))
  arrow::write_parquet(data.frame(id = 4:6, score = c("a", "b", "c")), file.path(dir, "p2.parquet"))
  pkg <- new_pkg()
  before <- fingerprint(pkg)
  expect_error(save_quiet(dir, "drift", package_dir = pkg), class = "projectData.arrow_schema_error")
  expect_error(save_quiet(dir, "drift", package_dir = pkg), "p2.parquet")
  expect_equal(fingerprint(pkg), before)

  csvs <- withr::local_tempdir()
  writeLines(c("a,b", "1,x"), file.path(csvs, "c1.csv"))
  writeLines(c("a,c", "2,y"), file.path(csvs, "c2.csv"))
  expect_error(save_quiet(csvs, "csvdrift", package_dir = pkg), class = "projectData.arrow_schema_error")

  conflict <- file.path(withr::local_tempdir(), "h")
  arrow::write_dataset(df, conflict, partitioning = "charge")
  for (one in list.files(conflict, "parquet$", recursive = TRUE, full.names = TRUE)) arrow::write_parquet(df, one)
  expect_error(save_quiet(conflict, "clash", package_dir = pkg, partitioning = "hive"), "also exist as physical columns")
})

test_that("objects are written as Parquet or IPC, partitioned only on request", {
  pkg <- new_pkg()
  save_quiet(df, "obj", package_dir = pkg, partitioning = "charge")
  ds <- open_saved(pkg, "obj")
  expect_s3_class(ds, "Dataset")
  expect_equal(ds$schema$GetFieldByName("charge")$type$ToString(), "int32")
  expect_same_rows(ds, df[, c("id", "source_file", "score", "peptide", "charge")], "id")

  # A string column of digits keeps its type instead of being re-inferred as integer.
  strs <- data.frame(code = c("007", "010", "007"), n = 1:3)
  save_quiet(strs, "codes", package_dir = pkg, partitioning = "code")
  expect_equal(open_saved(pkg, "codes")$schema$GetFieldByName("code")$type$ToString(), "string")
  expect_equal(sort(collect_any(open_saved(pkg, "codes"))$code), c("007", "007", "010"))

  ds_in <- arrow::open_dataset(file.path(res_dir(pkg, "obj"), "payload"), partitioning = arrow::hive_partition(charge = arrow::int32()))
  save_quiet(ds_in, "streamed", package_dir = pkg, format = "ipc")
  expect_same_rows(open_saved(pkg, "streamed"), df[, c("id", "source_file", "score", "peptide", "charge")], "id")

  save_quiet(arrow::as_arrow_table(df), "viaipc", package_dir = pkg, format = "ipc", partitioning = "source_file")
  expect_equal(projectData.arrow:::read_resource(res_dir(pkg, "viaipc"))$meta$format, "ipc")
  expect_equal(nrow(collect_any(open_saved(pkg, "viaipc"))), nrow(df))

  expect_error(save_quiet(df, "x1", package_dir = pkg, format = "csv"), "write the file yourself")
  expect_error(save_quiet(df, "x2", package_dir = pkg, format = "ipc_stream"), "write the file yourself")
  expect_error(save_quiet(df, "x3", package_dir = pkg, partitioning = "hive"), "repartitioned silently")
  expect_error(save_quiet(df, "x4", package_dir = pkg, partitioning = c(charge = "int32")), "take their types")
  expect_error(save_quiet(df, "x5", package_dir = pkg, partitioning = "nope"), "not in the object")
  expect_error(save_quiet(data.frame(f = factor(c("a", "b"))), "x6", package_dir = pkg, partitioning = "f"), "cannot be stored portably")
  expect_error(save_quiet(df, "x7", package_dir = pkg, parse_options = list(delimiter = ",")), "Unused")
  expect_error(save_quiet(df, "x8", package_dir = pkg, schema = arrow::schema(a = arrow::int32())), "file inputs")
})

test_that("a declared schema must agree with Parquet and IPC files", {
  inputs <- write_inputs(withr::local_tempdir())
  pkg <- new_pkg()
  good <- arrow::open_dataset(file.path(inputs, "data.parquet"))$schema
  save_quiet(file.path(inputs, "data.parquet"), "okschema", package_dir = pkg, schema = good)
  bad <- arrow::schema(id = arrow::int64(), charge = arrow::int32(), source_file = arrow::utf8(),
                       score = arrow::float64(), peptide = arrow::utf8())
  expect_error(save_quiet(file.path(inputs, "data.parquet"), "badschema", package_dir = pkg, schema = bad),
               "does not match the files")
})

# ---- delimited text: header and value guarantees -------------------------------------

csv_dir <- function(files, env = parent.frame()) {
  dir <- withr::local_tempdir(.local_envir = env)
  for (nm in names(files)) {
    path <- file.path(dir, nm)
    dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
    writeLines(files[[nm]], path)
  }
  dir
}

ab_schema <- function() arrow::schema(a = arrow::int32(), b = arrow::utf8())

test_that("every header-bearing fragment must match the declared schema's names and order", {
  pkg <- new_pkg()
  before <- fingerprint(pkg)
  fixtures <- list(
    swapped = list(c1.csv = c("a,b", "1,x"), c2.csv = c("b,a", "y,2")),
    renamed = list(c1.csv = c("a,b", "1,x"), c2.csv = c("a,c", "2,y")),
    short = list(c1.csv = c("a,b", "1,x"), c2.csv = c("a", "2")),
    extra = list(c1.csv = c("a,b", "1,x"), c2.csv = c("a,b,c", "2,y,z")),
    # Names that merely look right to a reader that ignored the header (all strings).
    late_of_many = list(c1.csv = c("a,b", "1,x"), c2.csv = c("a,b", "2,y"), c3.csv = c("b,a", "z,3"))
  )
  for (nm in names(fixtures)) {
    dir <- csv_dir(fixtures[[nm]])
    expect_error(save_quiet(dir, nm, package_dir = pkg, schema = ab_schema()), class = "projectData.arrow_schema_error")
    expect_equal(fingerprint(pkg), before)
  }
  err <- expect_error(save_quiet(csv_dir(fixtures$swapped), "msg", package_dir = pkg, schema = ab_schema()),
                      class = "projectData.arrow_schema_error")
  expect_match(conditionMessage(err), "c2.csv", fixed = TRUE)
  expect_match(conditionMessage(err), "(b, a)", fixed = TRUE)

  # Agreeing headers are accepted, and the data are read by name position as declared.
  ok <- csv_dir(list(c1.csv = c("a,b", "1,x"), c2.csv = c("a,b", "2,y")))
  save_quiet(ok, "ok", package_dir = pkg, schema = ab_schema())
  expect_equal(sort(collect_any(open_saved(pkg, "ok"))$a), 1:2)
})

test_that("the header check honours the delimiter, quoting and skipped rows", {
  pkg <- new_pkg()
  sch <- ab_schema()
  # A delimiter other than the default: "a,b" is one column named "a,b" under ";".
  bad <- csv_dir(list(f.csv = c("a,b", "1;x")))
  expect_error(save_quiet(bad, "semi_bad", package_dir = pkg, schema = sch, parse_options = list(delimiter = ";")),
               class = "projectData.arrow_schema_error")
  good <- csv_dir(list(f.csv = c("a;b", "1;x")))
  save_quiet(good, "semi", package_dir = pkg, schema = sch, parse_options = list(delimiter = ";"))
  # Quoted names are unquoted before comparison.
  quoted <- csv_dir(list(f.csv = c("\"a\",\"b\"", "1,x")))
  save_quiet(quoted, "quoted", package_dir = pkg, schema = sch)
  # The header is the row after the skipped ones, in every fragment.
  skipped <- csv_dir(list(f1.csv = c("preamble", "a,b", "1,x"), f2.csv = c("preamble", "b,a", "y,2")))
  expect_error(save_quiet(skipped, "skip_bad", package_dir = pkg, schema = sch, parse_options = list(skip_rows = 1L)),
               class = "projectData.arrow_schema_error", regexp = "f2.csv")
  skipped_ok <- csv_dir(list(f1.csv = c("preamble", "a,b", "1,x"), f2.csv = c("preamble", "a,b", "2,y")))
  save_quiet(skipped_ok, "skip_ok", package_dir = pkg, schema = sch, parse_options = list(skip_rows = 1L))
  expect_equal(sort(collect_any(open_saved(pkg, "skip_ok"))$a), 1:2)
})

test_that("headerless files and partition fields from directory names are not checked against a header", {
  pkg <- new_pkg()
  sch <- ab_schema()
  # No header row: there is nothing to compare, and the first line is data.
  headerless <- csv_dir(list(f.csv = c("1,x", "2,y")))
  save_quiet(headerless, "nohdr", package_dir = pkg, schema = sch, parse_options = list(header = FALSE))
  expect_equal(sort(collect_any(open_saved(pkg, "nohdr"))$a), 1:2)
  # A header row that is to be ignored is skipped, not matched.
  ignored <- csv_dir(list(f.csv = c("Col A,Col B", "1,x")))
  save_quiet(ignored, "ignored", package_dir = pkg, schema = sch, parse_options = list(header = FALSE, skip_rows = 1L))
  expect_equal(collect_any(open_saved(pkg, "ignored"))$b, "x")

  # `part` lives in the directory name, so the file header lists only a and b.
  with_part <- arrow::schema(a = arrow::int32(), b = arrow::utf8(), part = arrow::int32())
  parted <- csv_dir(list("part=1/f.csv" = c("a,b", "1,x"), "part=2/f.csv" = c("a,b", "2,y")))
  save_quiet(parted, "parted", package_dir = pkg, schema = with_part, partitioning = "hive")
  expect_equal(sort(collect_any(open_saved(pkg, "parted"))$part), 1:2)
  # ...and a fragment that repeats the key as a column is wrong, in any fragment.
  clash <- csv_dir(list("part=1/f.csv" = c("a,b", "1,x"), "part=2/f.csv" = c("part,a,b", "2,2,y")))
  expect_error(save_quiet(clash, "clash", package_dir = pkg, schema = with_part, partitioning = "hive"),
               class = "projectData.arrow_schema_error", regexp = "part=2/f.csv")
})

test_that("a value that cannot be converted beyond the first parser block surfaces at the first scan that reads it", {
  pkg <- new_pkg()
  # ~6.6 MB, far past the first block; the bad value is the last line.
  rows <- c("a,b", rep("1234567,xx", 600000L), "oops,y")
  dir <- csv_dir(list(big.csv = rows))
  before <- fingerprint(pkg)
  # Authoring validates only the start of each file, so it succeeds...
  expect_no_error(save_quiet(dir, "late", package_dir = pkg, schema = ab_schema()))
  # ...and retrieval stays lazy: no error until a query scans the offending value.
  ds <- expect_no_error(open_saved(pkg, "late"))
  expect_s3_class(ds, "Dataset")
  expect_error(dplyr::collect(dplyr::summarise(ds, total = sum(a))), "invalid value")
  # The same file with its bad value inside the validated start is rejected at authoring.
  early <- csv_dir(list(early.csv = c("a,b", "oops,y", rep("1234567,xx", 10L))))
  expect_error(save_quiet(early, "early", package_dir = pkg, schema = ab_schema()), class = "projectData.arrow_schema_error")
})
