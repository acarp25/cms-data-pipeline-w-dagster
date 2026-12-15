select *
from {{ ref('county_enrollment_history') }}
where report_month = (select max(report_month) from {{ ref('county_enrollment_history') }})
