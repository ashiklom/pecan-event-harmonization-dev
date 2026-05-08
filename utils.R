#!/usr/bin/env Rscript

# nolint start
ALL_EVENT_TYPES <- c(
  "irrigation",
  "planting",
  "harvest",
  "tillage",
  "leafon",
  "leafoff"
)

NO_EVENT_ENSEMBLE <- "_NO_EVENT_ENSEMBLE"
# nolint end

get_event_ensemble_ids <- function(
  parquet_dir,
  event_types = NULL,
  event_paths = NULL
) {
  explicit_event_types <- !is.null(event_types)
  if (!explicit_event_types) {
    event_types <- ALL_EVENT_TYPES
  }
  conn <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(conn))
  results <- list()
  for (event_type in event_types) {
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
    ads <- arrow::open_dataset(fname)
    if (!("event_member_id" %in% names(ads))) {
      results[[event_type]] <- NO_EVENT_ENSEMBLE
      next
    }
    results[[event_type]] <- glue::glue(
      "SELECT DISTINCT event_member_id FROM read_parquet('{fname}')"
    ) |>
      dplyr::sql() |>
      dplyr::tbl(src = conn) |>
      dplyr::pull("event_member_id")
  }
  results
}

parquet2json <- function(
  parquet_dir,
  events_ensemble_manifest,
  site_ids = NULL,
  start_date = NULL,
  end_date = NULL,
  event_paths = NULL,
  event_types = NULL,
  pecan_events_version = "0.1.2"
) {
  all_events_list <- list()
  explicit_event_types <- !is.null(event_types)
  if (!explicit_event_types) {
    event_types <- ALL_EVENT_TYPES
  }
  conn <- DBI::dbConnect(duckdb::duckdb())
  for (event_type in event_types) {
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
    dat <- dplyr::tbl(
      conn,
      dplyr::sql(glue::glue("SELECT * FROM read_parquet('{fname}')"))
    )
    if (!is.null(site_ids)) {
      dat <- dat |>
        dplyr::filter(.data$site_id %in% .env$site_ids)
    }
    if (!is.null(start_date)) {
      dat <- dat |>
        dplyr::filter(.data$date >= .env$start_date)
    }
    if (!is.null(end_date)) {
      dat <- dat |>
        dplyr::filter(.data$date >= .env$end_date)
    }
    pick_ensembles <- unique(events_ensemble_manifest[[event_type]])
    is_no_ens <- pick_ensembles == NO_EVENT_ENSEMBLE
    if (!all(is_no_ens)) {
      if (any(is_no_ens)) {
        stop(
          "In ", shQuote(event_type),
          ": Cannot mix ", NO_EVENT_ENSEMBLE,
          " with actual ensemble members."
        )
      }
      dat <- dat |>
        dplyr::filter(.data$event_member_id %in% .env$pick_ensembles)
    }
    dlocal <- dat |>
      dplyr::collect() |>
      dplyr::as_tibble()
    dnested <- dlocal |>
      dplyr::mutate(
        pecan_events_version = .env$pecan_events_version,
        event_type = .env$event_type,
        date = strftime(.data$date, "%Y-%m-%d"),
        site_id = as.character(.data$site_id)
      ) |>
      tidyr::nest(.key = "events", .by = dplyr::any_of(c(
        "pecan_events_version",
        "site_id",
        "event_member_id"
      ))) |>
      dplyr::mutate(
        events = purrr::map(.data$events, purrr::transpose)
      )
    if (!("event_member_id" %in% colnames(dnested))) {
      dnested <- dnested |>
        dplyr::mutate(event_member_id = NO_EVENT_ENSEMBLE)
    }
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
  message("Writing event files")
  nevent <- nrow(combined_events)
  pb <- utils::txtProgressBar(1, nevent)
  for (irow in seq_len(nevent)) {
    drow <- combined_events[irow, ]
    event_data <- drow[["event_data"]][[1]]
    outfile <- drow[["json_path"]]
    jsonlite::write_json(event_data, outfile, pretty = TRUE, auto_unbox = TRUE)
    utils::setTxtProgressBar(pb, irow)
  }
  close(pb)
  combined_events
}
