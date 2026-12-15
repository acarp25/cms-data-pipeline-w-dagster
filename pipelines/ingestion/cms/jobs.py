import dagster as dg

from . import assets

# the CMS asset plus everything downstream of it (the dbt models)
cms_with_downstream = dg.AssetSelection.assets(
    assets.medicare_advantage_enrollment_by_state_county_contract
).downstream()

cms_refresh = dg.define_asset_job(
    name = "cms_refresh",
    selection=cms_with_downstream,
)
