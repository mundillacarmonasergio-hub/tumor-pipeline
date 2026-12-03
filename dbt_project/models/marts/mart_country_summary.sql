-- One row per normalized country label, including missing country values.
-- No population denominator is available; proportions describe the dataset only.
with staged as (
    select
        coalesce(nullif(lower(trim(country)), ''), 'unknown') as country,
        tumor_type
    from {{ ref('stg_tumores') }}
),
aggregated as (
    select
        country,
        count(*) as record_count,
        count(*) filter (where tumor_type = 'benign') as benign_label_count,
        count(*) filter (where tumor_type = 'malignant') as malignant_label_count,
        count(*) filter (
            where tumor_type is null or tumor_type not in ('benign', 'malignant')
        ) as other_label_count
    from staged
    group by country
)

select
    country,
    record_count,
    benign_label_count,
    malignant_label_count,
    other_label_count,
    round(100.0 * malignant_label_count / nullif(record_count, 0), 2)
        as malignant_label_pct
from aggregated
