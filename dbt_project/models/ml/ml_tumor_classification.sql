-- Educational supervised-learning input. One row per labeled source record.
-- Explicit allowlist: no treatment, survival, tumor-presence flag or post-diagnosis proxies.
-- Feature availability before classification must be verified with source provenance.
select
    s.record_id,
    audit.file_sha256 as source_sha256,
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
from {{ ref('stg_tumores') }} s
cross join (
    select file_sha256 from {{ source('raw', 'ingestion_audit') }}
    order by run_id desc limit 1
) audit
where tumor_type in ('benign', 'malignant')
