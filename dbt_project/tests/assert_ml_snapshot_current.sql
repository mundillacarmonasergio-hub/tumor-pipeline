with latest as (
    select file_sha256 from {{ source('raw','ingestion_audit') }}
    order by run_id desc limit 1
)
select m.record_id
from {{ ref('ml_tumor_classification') }} m
left join latest l on true
where m.source_sha256 is distinct from l.file_sha256
