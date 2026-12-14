"""Dagster Definitions entrypoint loaded by webserver and daemon."""

from __future__ import annotations

from dagster import (
    Definitions,
    ScheduleDefinition,
    build_schedule_from_partitioned_job,
    define_asset_job,
)

from pm_platform.pipeline.assets import (
    bronze_prediction_compaction,
    check_silver_ticks_no_null_ts_utc,
    check_silver_ticks_non_empty,
    check_silver_ticks_prices_in_unit_interval,
    silver_dukascopy_reference,
    silver_fred_reference,
    silver_prediction_ticks,
)

silver_daily_job = define_asset_job(
    name="silver_daily_job",
    selection=[
        bronze_prediction_compaction,
        silver_prediction_ticks,
        silver_dukascopy_reference,
    ],
)

silver_daily_schedule = build_schedule_from_partitioned_job(
    job=silver_daily_job,
    name="silver_daily_schedule",
    hour_of_day=1,
    minute_of_hour=15,
)

silver_fred_job = define_asset_job(
    name="silver_fred_job",
    selection=[silver_fred_reference],
)

silver_fred_daily_schedule = ScheduleDefinition(
    name="silver_fred_daily_schedule",
    job=silver_fred_job,
    cron_schedule="30 6 * * *",
    execution_timezone="UTC",
)

defs = Definitions(
    assets=[
        bronze_prediction_compaction,
        silver_prediction_ticks,
        silver_dukascopy_reference,
        silver_fred_reference,
    ],
    asset_checks=[
        check_silver_ticks_non_empty,
        check_silver_ticks_prices_in_unit_interval,
        check_silver_ticks_no_null_ts_utc,
    ],
    jobs=[
        silver_daily_job,
        silver_fred_job,
    ],
    schedules=[
        silver_daily_schedule,
        silver_fred_daily_schedule,
    ],
)
