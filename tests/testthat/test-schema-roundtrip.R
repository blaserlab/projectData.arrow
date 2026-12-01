test_that("schemas survive serialization with their types, nullability and metadata", {
  s <- arrow::schema(
    arrow::field("i64", arrow::int64()),
    arrow::field("dict", arrow::dictionary(arrow::int8(), arrow::utf8())),
    arrow::field("ts", arrow::timestamp("us", "America/New_York")),
    arrow::field("nested", arrow::list_of(arrow::struct(x = arrow::float64(), y = arrow::utf8()))),
    arrow::field("strict", arrow::int32(), nullable = FALSE),
    arrow::field("dec", arrow::decimal128(10, 2))
  )
  s <- s$WithMetadata(list(origin = "test"))
  dir <- withr::local_tempdir()
  projectData.arrow:::write_resource_files(
    dir, list(name = "x", format = "parquet", access = "dataset", partition_style = "none",
              partition_fields = character(), parse_options = NULL, codec = character()),
    s, data.frame(path = "payload/a", bytes = 1, md5 = "x")
  )
  back <- projectData.arrow:::read_schema_file(dir)
  expect_true(back$Equals(s, check_metadata = TRUE))
  expect_false(back$GetFieldByName("strict")$nullable)
  expect_equal(back$GetFieldByName("ts")$type$timezone(), "America/New_York")
  expect_match(back$GetFieldByName("dict")$type$ToString(), "^dictionary<values=string, indices=int8")
})

test_that("parser options encode and decode without loss", {
  opts <- list(delimiter = "\t", quote = NA_character_, header = FALSE, skip_rows = 2L)
  expect_equal(projectData.arrow:::decode_parse_options(projectData.arrow:::encode_parse_options(opts)), opts)
  opts <- list(delimiter = ";", quote = "'", header = TRUE, skip_rows = 0L)
  expect_equal(projectData.arrow:::decode_parse_options(projectData.arrow:::encode_parse_options(opts)), opts)
  expect_error(projectData.arrow:::decode_parse_options("delimiter=x"), "malformed")
})
