with expected as (
    select record_id,
        case tumor_type when 'benign' then 0 when 'malignant' then 1 end as target_malignant
    from {{ ref('stg_tumores') }}
    where tumor_type in ('benign', 'malignant')
),
actual as (
    select record_id, target_malignant from {{ ref('ml_tumor_classification') }}
)
select coalesce(e.record_id, a.record_id) as record_id
from expected e full outer join actual a using (record_id)
where e.record_id is null or a.record_id is null
   or e.target_malignant is distinct from a.target_malignant
