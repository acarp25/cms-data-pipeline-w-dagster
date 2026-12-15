with monthly as (
    select
        fips_code,
        any_value(state) as state,
        any_value(county) as county,
        report_month,
        cast(sum(enrolled) as bigint) as total_enrollment
    from {{ ref('stg_cms__enrollment') }}
    group by fips_code, report_month
),

compared as (
    select
        *,
        lag(report_month) over county_months as previous_month,
        lag(total_enrollment) over county_months as previous_total_enrollment
    from monthly
    window county_months as (partition by fips_code order by report_month)
)

select
    fips_code,
    state,
    county,
    report_month,
    total_enrollment,
    previous_month,
    previous_total_enrollment,
    total_enrollment - previous_total_enrollment as enrollment_change,
    (total_enrollment - previous_total_enrollment) / nullif(previous_total_enrollment, 0) as enrollment_change_pct
from compared
