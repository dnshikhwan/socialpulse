-- One row per video per snapshot_date (latest ingestion wins on duplicates).
select
    video_id,
    channel_id,
    title as video_title,
    description as video_description,
    published_at,
    cast(duration_seconds as bigint) as duration_seconds,
    cast(view_count as bigint) as view_count,
    cast(like_count as bigint) as like_count,  -- null when the creator hides likes
    cast(comment_count as bigint) as comment_count,  -- null when comments are disabled
    cast(snapshot_date as date) as snapshot_date,
    ingested_at
from {{ source('youtube', 'videos') }}
qualify row_number() over (
    partition by video_id, snapshot_date
    order by ingested_at desc
) = 1
