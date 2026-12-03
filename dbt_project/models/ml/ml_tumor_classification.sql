-- Educational supervised-learning input. One row per labeled source record.
-- Explicit allowlist: no treatment, survival, tumor-presence flag or post-diagnosis proxies.
-- Feature availability before classification must be verified with source provenance.
select
    record_id,
    age,
    gender,
    smoking_history,
    alcohol_consumption,
    head_injury_history,
    chronic_illness,
    diabetes,
    family_history,
    case tumor_type when 'benign' then 0 when 'malignant' then 1 end
        as target_malignant
from {{ ref('stg_tumores') }}
where tumor_type in ('benign', 'malignant')
