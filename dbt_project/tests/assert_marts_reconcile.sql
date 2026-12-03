-- Singular dbt test: return a row whenever a mart loses or duplicates staging rows,
-- or when its component counts fail to reconcile.
with staging_total as (
    select count(*) as expected_count from {{ ref('stg_tumores') }}
),
type_total as (
    select coalesce(sum(record_count), 0) as actual_count
    from {{ ref('mart_tumor_type_summary') }}
),
country_total as (
    select coalesce(sum(record_count), 0) as actual_count
    from {{ ref('mart_country_summary') }}
)

select 'type_total' as check_name
from staging_total cross join type_total
where expected_count <> actual_count

union all

select 'country_total' as check_name
from staging_total cross join country_total
where expected_count <> actual_count

union all

select 'presence_flags:' || tumor_type as check_name
from {{ ref('mart_tumor_type_summary') }}
where record_count <> presence_flag_true_count + presence_flag_false_count
    + presence_flag_unknown_count
    or records_with_age > record_count

union all

select 'country_labels:' || country as check_name
from {{ ref('mart_country_summary') }}
where record_count <> benign_label_count + malignant_label_count + other_label_count
    or malignant_label_pct < 0
    or malignant_label_pct > 100
