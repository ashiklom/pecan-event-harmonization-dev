#!/usr/bin/env Rscript

irr_path <- "/projectnb/dietzelab/ccmmf/usr/ashiklom/event-outputs/irrigation_all"

outdir <- "_output"
dir.create(outdir, showWarnings = FALSE, recursive = TRUE)

dbdir <- file.path(Sys.getenv("TMPDIR", "/tmp"), "temp.duckdb")
conn <- DBI::dbConnect(duckdb::duckdb(dbdir = dbdir))

DBI::dbExecute(conn, glue::glue("
  COPY (
    SELECT
      CAST (parcel_id AS INTEGER) as site_id,
      ens_id AS irrigation_member_id,
      date,
      amount_mm,
      method
    FROM read_parquet('{irr_path}')
    ORDER BY site_id, event_member_id, date
  ) TO
  '{outdir}/irrigation.parquet' 
  (FORMAT PARQUET, COMPRESSION ZSTD, OVERWRITE)
  "
))
