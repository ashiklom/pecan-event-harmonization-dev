#!/usr/bin/env Rscript

source("utils.R")

event_prefix <- "_events/"
dir.create(event_prefix, showWarnings = FALSE, recursive = TRUE)
parquet_dir <- "_output"
n_ensembles <- 20
site_ids <- c(0, 1, 10, 100, 1000, 100005)
# site_ids <- seq(1, 100)
# site_ids <- seq(1, 500)

events_ensemble_manifest <- generate_events_manifest(
  parquet_dir,
  n_ensembles,
  output_prefix = event_prefix
)

events_files <- parquet2json(
  parquet_dir,
  events_ensemble_manifest,
  site_ids = site_ids
)

schema_file <- "/projectnb/dietzelab/ccmmf/usr/ashiklom/pecan/develop/modules/data.land/inst/events_schema_v0.1.2.json"
for (path in events_files[["json_path"]]) {
  message("validating ", path)
  jsonvalidate::json_validate(path, schema_file, engine = "ajv", verbose = TRUE, error = TRUE)
}
