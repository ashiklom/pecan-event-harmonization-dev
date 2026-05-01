#!/usr/bin/env Rscript

# nolint start
ALL_EVENT_TYPES <- c(
  "irrigation",
  "planting",
  "harvest",
  "tillage",
  "phenology"
)
# nolint end

generate_events_manifest <- function(
  parquet_dir,
  n_ensembles,
  ensemble_ids = NULL,
  ensemble_id_prefix = "ens_",
  output_json_paths = NULL,
  output_prefix = NULL,
  event_types = NULL,
  event_paths = NULL
) {
  if (!is.null(ensemble_ids)) {
    if (!missing(n_ensembles)) {
      stop("Cannot pass `n_ensembles` and `ensemble_ids` together.")
    }
    n_ensembles <- length(ensemble_ids)
  } else {
    ensemble_ids <- paste0(ensemble_id_prefix, seq_len(n_ensembles))
  }
  output_json_paths <- output_json_paths %||%
    paste0(output_prefix, "events_", ensemble_ids, ".json")
  stopifnot(length(output_json_paths) == length(ensemble_ids))

  explicit_event_types <- !is.null(event_types)
  if (!explicit_event_types) {
    event_types <- ALL_EVENT_TYPES
  }
  result <- dplyr::tibble(
    ensemble_id = ensemble_ids,
    json_path = output_json_paths
  )
  conn <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(conn))
  for (event_type in event_types) {
    message("Processing ", event_type)
    fname <- event_paths[[event_type]] %||% file.path(
      parquet_dir,
      sprintf("%s.parquet", event_type)
    )
    if (!file.exists(fname)) {
      # If we explicitly request events, fail if we can't find them.
      if (explicit_event_types) {
        stop(
          "Event type ", shQuote(event_type), " requested but ",
          shQuote(fname), " not found."
        )
      } else {
        # ...but if we just request all events implicitly, it's OK if some
        # events are missing.
        next
      }
    }
    # fname <- "_output/irrigation.parquet"
    all_ensemble_ids <- DBI::dbGetQuery(conn, glue::glue("
      SELECT DISTINCT event_member_id FROM read_parquet('{fname}')
      "
    ))[["event_member_id"]]
    if (n_ensembles == length(all_ensemble_ids)) {
      pick_ensembles <- all_ensemble_ids
    } else {
      pick_ensembles <- sample(
        all_ensemble_ids,
        n_ensembles,
        replace = n_ensembles > length(all_ensemble_ids)
      )
    }
    result[[event_type]] <- pick_ensembles
  }
  result
}

parquet2json <- function(
  parquet_dir,
  events_ensemble_manifest,
  site_ids = NULL,
  start_date = NULL,
  end_date = NULL,
  event_paths = NULL,
  event_types = NULL,
  pecan_events_version = "0.1.1"
) {
  all_events_list <- list()
  explicit_event_types <- !is.null(event_types)
  if (!explicit_event_types) {
    event_types <- ALL_EVENT_TYPES
  }
  conn <- DBI::dbConnect(duckdb::duckdb())
  duckdb::duckdb_register(conn, "ensemble", events_ensemble_manifest)
  ensemble_tbl <- dplyr::tbl(conn, "ensemble")
  if (!is.null(site_ids)) {
    duckdb::duckdb_register(
      conn,
      "sites",
      dplyr::tibble(site_id = site_ids)
    )
    sites_tbl <- dplyr::tbl(conn, "sites")
  }
  for (event_type in event_types) {
    message("Processing ", event_type)
    fname <- event_paths[[event_type]] %||% file.path(
      parquet_dir,
      sprintf("%s.parquet", event_type)
    )
    if (!file.exists(fname)) {
      # If we explicitly request events, fail if we can't find them.
      if (explicit_event_types) {
        stop(
          "Event type ", shQuote(event_type), " requested but ",
          shQuote(fname), " not found."
        )
      } else {
        # ...but if we just request all events implicitly, it's OK if some
        # events are missing.
        next
      }
    }
    duckdb::duckdb_register_arrow(conn, event_type, arrow::open_dataset(fname))
    dat <- dplyr::tbl(conn, event_type)
    if (!is.null(site_ids)) {
      dat <- dat |>
        dplyr::semi_join(sites_tbl, by = "site_id")
    }
    if (!is.null(start_date)) {
      dat <- dat |>
        dplyr::filter(.data$date >= !!start_date)
    }
    if (!is.null(end_date)) {
      dat <- dat |>
        dplyr::filter(.data$date >= !!end_date)
    }
    dlocal <- dat |>
      dplyr::semi_join(
        ensemble_tbl,
        by = c("event_member_id" = event_type)
      ) |>
      dplyr::collect() |>
      dplyr::as_tibble()
    dnested <- dlocal |>
      dplyr::mutate(
        pecan_events_version = !!pecan_events_version,
        event_type = !!event_type,
        date = strftime(date, "%Y-%m-%d"),
        site_id = as.character(.data$site_id)
      ) |>
      tidyr::nest(.key = "events", .by = c(
        "pecan_events_version",
        "site_id",
        "event_member_id"
      )) |>
      dplyr::mutate(
        events = purrr::map(events, purrr::transpose)
      )
    manifest_join <- events_ensemble_manifest |>
      dplyr::select(dplyr::all_of(c(
        "ensemble_id",
        "json_path",
        event_member_id = event_type
      )))
    dfinal <- manifest_join |>
      dplyr::left_join(
        dnested,
        by = "event_member_id",
        relationship = "many-to-many"
      ) |>
      dplyr::select(-"event_member_id")
    all_events_list[[event_type]] <- dfinal
  }
  combined_events <- all_events_list |>
    dplyr::bind_rows() |>
    dplyr::summarize(
      events = list(purrr::list_c(.data$events)),
      .by = c("pecan_events_version", "site_id", "ensemble_id", "json_path")
    ) |>
    tidyr::nest(
      .key = "event_data",
      .by = c("ensemble_id", "json_path")
    )
  for (irow in seq_len(nrow(combined_events))) {
    drow <- combined_events[irow, ]
    event_data <- drow[["event_data"]][[1]]
    outfile <- drow[["json_path"]]
    jsonlite::write_json(event_data, outfile, pretty = TRUE, auto_unbox = TRUE)
  }
  combined_events
}
