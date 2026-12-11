-- One row per comment per snapshot_date (latest ingestion wins on duplicates).
-- Comment text is untrusted user content: it is stored as data and never interpreted.
select
    comment_id,
    video_id,
    channel_id,
    author_channel_id_hash,
    text as comment_text,
    cast(like_count as bigint) as like_count,
    cast(reply_count as bigint) as reply_count,
    published_at,
    updated_at,
    content_hash,
    cast(snapshot_date as date) as snapshot_date,
    ingested_at
from {{ source('youtube', 'comments') }}
qualify row_number() over (
    partition by comment_id, snapshot_date
    order by ingested_at desc
) = 1
