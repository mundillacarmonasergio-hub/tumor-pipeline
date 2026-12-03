with expected as (
    select record_id, age, gender, smoking_history, alcohol_consumption,
        head_injury_history, chronic_illness, diabetes, family_history,
        case tumor_type when 'benign' then 0 when 'malignant' then 1 end as target_malignant
    from {{ ref('stg_tumores') }}
    where tumor_type in ('benign', 'malignant')
),
actual as (
    select record_id, age, gender, smoking_history, alcohol_consumption,
        head_injury_history, chronic_illness, diabetes, family_history, target_malignant
    from {{ ref('ml_tumor_classification') }}
)
select coalesce(e.record_id, a.record_id) as record_id
from expected e full outer join actual a using (record_id)
where e.record_id is null or a.record_id is null
   or e.target_malignant is distinct from a.target_malignant
   or e.age is distinct from a.age
   or e.gender is distinct from a.gender
   or e.smoking_history is distinct from a.smoking_history
   or e.alcohol_consumption is distinct from a.alcohol_consumption
   or e.head_injury_history is distinct from a.head_injury_history
   or e.chronic_illness is distinct from a.chronic_illness
   or e.diabetes is distinct from a.diabetes
   or e.family_history is distinct from a.family_history
