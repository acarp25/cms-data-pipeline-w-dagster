select
    lpad(cast("FIPS Code" as varchar), 5, '0') as fips_code,
    "SSA Code" as ssa_code,
    "State" as state,
    "County" as county,
    "Contract ID" as contract_id,
    "Organization Name" as organization_name,
    "Organization Type" as organization_type,
    "Plan Type" as plan_type,
    "Enrolled" as enrolled,
    cast(strptime(partition_key, '%B-%Y') as date) as report_month
from {{ source('cms', 'medicare_advantage_enrollment_by_state_county_contract') }}
