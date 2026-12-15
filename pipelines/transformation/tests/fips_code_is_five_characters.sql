select * from {{ ref('stg_cms__enrollment') }}
where length(fips_code) <> 5
