import datetime as dt

import dagster as dg
import requests

from . import jobs
from . import assets
from .urls import find_url

@dg.sensor(
    job=jobs.cms_refresh,
    minimum_interval_seconds=60*60, # check every hour
    description="Sensor to check for new monthly Medicare Advantage Enrollment data",
)
def medicare_advantage_enrollment_by_state_county_contract_sensor(context: dg.SensorEvaluationContext):
    if context.cursor:
        context.log.info(f"Resuming from cursor: {context.cursor}")
        previous_month_year = context.cursor
        # parse the previous cursor (e.g. "November-2025") then compute next month
        prev_dt = dt.datetime.strptime(previous_month_year, "%B-%Y")
        # advance by exactly one month
        year = prev_dt.year + (prev_dt.month // 12)
        month = prev_dt.month % 12 + 1
        next_dt = dt.datetime(year, month, 1)
        month_year = next_dt.strftime("%B-%Y")
    else:
        # Start with January 2024
        context.log.info("No cursor found, starting from January 2024")
        month_year = dt.datetime(2024, 1, 1).strftime("%B-%Y")
    
    #month-year -> november-2025
    context.log.info(f"Checking data availability for {month_year}")
    try:
        url = find_url(month_year, context.log)
    except requests.RequestException as e:
        context.log.error(str(e))
        return dg.SkipReason(str(e))
    if not url:
        context.log.warning(f"Data source not found at any tested URL for {month_year}. No run will be triggered.")
        return dg.SkipReason(f"Data for {month_year} not yet available.")

    context.update_cursor(month_year)
    return dg.SensorResult(
        run_requests=[
            dg.RunRequest(
                run_key=f"{month_year}",
                partition_key=month_year,
                run_config={
                    "ops": {
                        "medicare_advantage_enrollment_by_state_county_contract": {
                            "config": {"url": url}
                        }
                    }
                },
            )
        ],
        dynamic_partitions_requests=[assets.cms_monthly_partitions.build_add_request([month_year])],
    )
