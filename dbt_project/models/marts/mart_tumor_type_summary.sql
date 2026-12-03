-- One row per normalized label in the source dataset.
-- These are descriptive dataset counts, not clinical or epidemiological estimates.
with staged as (
    select
        coalesce(nullif(trim(tumor_type), ''), 'unknown') as tumor_type,
        age,
        brain_tumor_present
    from {{ ref('stg_tumores') }}
)

select
    tumor_type,
    count(*) as record_count,
    count(age) as records_with_age,
    round(avg(age::numeric), 2) as mean_age,
    count(*) filter (where brain_tumor_present is true) as presence_flag_true_count,
    count(*) filter (where brain_tumor_present is false) as presence_flag_false_count,
    count(*) filter (where brain_tumor_present is null) as presence_flag_unknown_count
from staged
group by tumor_type
