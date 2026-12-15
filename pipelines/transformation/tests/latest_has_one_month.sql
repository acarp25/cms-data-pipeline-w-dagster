select count(distinct report_month) as months
from {{ ref('county_enrollment_latest') }}
having count(distinct report_month) <> 1
