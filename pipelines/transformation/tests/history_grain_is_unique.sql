select fips_code, report_month
from {{ ref('county_enrollment_history') }}
group by fips_code, report_month
having count(*) > 1
