-- One row per channel per snapshot_date. A re-run normally overwrites the day's partition, but
-- if a partition ever holds the same channel twice we keep the most recently ingested row.
select
    channel_id,
    handle as channel_handle,
    title as channel_title,
    cast(subscriber_count as bigint) as subscriber_count,
    cast(view_count as bigint) as view_count,
    cast(video_count as bigint) as video_count,
    cast(snapshot_date as date) as snapshot_date,
    ingested_at
from {{ source('youtube', 'channels') }}
qualify row_number() over (
    partition by channel_id, snapshot_date
    order by ingested_at desc
) = 1
