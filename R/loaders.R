#' Loader declarations for projectData
#'
#' Declares the two loaders this adapter contributes to the projectData
#' framework. `projectData.arrow::dataset` returns a reusable native Arrow
#' Dataset (storage `"disk-backed"`); `projectData.arrow::table` materializes a
#' native Arrow Table at first access (storage `"memory"`). Which one serves a
#' resource is decided once, while authoring, and recorded in the resource.
#'
#' projectData finds this function by its default export name and registers
#' both loaders without calling `discover`, `validate` or `open`. Discovery and
#' validation read only small metadata files and file names; no Arrow reader is
#' opened until a resource is first retrieved. The package has no registration
#' side effects when attached or loaded.
#'
#' @return A list of two `projectData::data_loader()` declarations.
#' @examples
#' vapply(projectData_loaders(), function(l) l$id, "")
#' @export
projectData_loaders <- function() {
  list(
    arrow_loader("dataset", "disk-backed"),
    arrow_loader("table", "memory")
  )
}

arrow_loader <- function(mode, storage) {
  projectData::data_loader(
    id = loader_ids[[mode]],
    open = function(descriptor, paths, context) {
      open_descriptor(descriptor, paths, context, mode)
    },
    discover = function(root, context) discover_descriptors(root, mode),
    validate = function(descriptor, root, context) validate_descriptor(descriptor, root, mode),
    storage = storage,
    needs_work_dir = FALSE
  )
}

resource_name_from_source <- function(source) {
  if (!is_string(source) || !is_plain_relative(source)) return(NA_character_)
  parts <- strsplit(source, "/", fixed = TRUE)[[1L]]
  if (length(parts) != 2L || !identical(parts[[1L]], "extdata") || !endsWith(parts[[2L]], resource_suffix)) {
    return(NA_character_)
  }
  sub(paste0(resource_suffix, "$"), "", parts[[2L]])
}

# Lists owned, marked directories whose recorded access matches the loader.
discover_descriptors <- function(root, mode) {
  extdata <- file.path(root, "extdata")
  if (!dir.exists(extdata)) return(NULL)
  dirs <- list.files(extdata, pattern = paste0("\\", resource_suffix, "$"))
  found <- lapply(dirs, function(d) {
    name <- sub(paste0("\\", resource_suffix, "$"), "", d)
    full <- file.path(extdata, d)
    if (is_symlink(full) || !dir.exists(full)) return(NULL)
    r <- read_resource(full)
    if (!is.null(r$problem) || !identical(r$meta$name, name) || !identical(r$meta$access, mode)) return(NULL)
    list(resource = name, source = paste0("extdata/", d), objects = name,
         recorded_class = recorded_classes[[mode]])
  })
  found <- found[!vapply(found, is.null, NA)]
  if (length(found)) found else NULL
}

# The rules relating Resource, Source and Objects. They need only the manifest
# record, so pruning applies them to a retained damaged record too. Returns TRUE
# or the first problem.
check_descriptor_fields <- function(descriptor) {
  name <- resource_name_from_source(descriptor$source)
  if (is.na(name)) {
    return("Source must be extdata/<name>.pdarrow, a plain relative path")
  }
  if (!identical(descriptor$objects, name)) {
    return(paste0("Objects must be exactly '", name, "'"))
  }
  if (!identical(descriptor$resource, name)) {
    return(paste0("Resource must be '", name, "' to match its Source"))
  }
  TRUE
}

validate_descriptor <- function(descriptor, root, mode) {
  verdict <- check_descriptor_fields(descriptor)
  if (!isTRUE(verdict)) return(verdict)
  name <- resource_name_from_source(descriptor$source)
  verdict <- check_resource(file.path(root, descriptor$source), name, mode)
  if (isTRUE(verdict)) TRUE else paste0("resource '", name, "': ", verdict)
}

open_descriptor <- function(descriptor, paths, context, mode) {
  name <- resource_name_from_source(descriptor$source)
  if (is.na(name)) abort_pdarrow("Invalid Source '", descriptor$source, "'.")
  if (!is_string(paths$source) || !is_inside(paths$source, paths$root)) {
    abort_pdarrow("Resource '", name, "' resolves outside the installed package root.",
                  class = "projectData.arrow_open_error")
  }
  stats::setNames(list(open_resource(paths$source, name, mode)), descriptor$objects)
}
