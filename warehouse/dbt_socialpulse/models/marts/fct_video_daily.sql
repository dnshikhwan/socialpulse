-- One row per video per snapshot_date, with engagement and growth-speed metrics.
with videos as (
    select * from {{ ref('stg_youtube__videos') }}
),

with_previous as (
    select
        *,
        lag(snapshot_date) over by_video as previous_snapshot_date,
        lag(ingested_at) over by_video as previous_ingested_at,
        lag(view_count) over by_video as previous_view_count,
        date_diff('second', published_at, ingested_at) / 3600.0 as hours_since_publish,
        -- YouTube reports a zero duration while a stream is live or a premiere is upcoming; the
        -- view count is not meaningful then (e.g. 1 view with 4,000+ likes was seen in real data).
        coalesce(duration_seconds = 0, false) as is_live
    from videos
    window by_video as (partition by video_id order by snapshot_date)
),

with_deltas as (
    select
        *,
        case
            when date_diff('day', previous_snapshot_date, snapshot_date) = 1
                then view_count - previous_view_count
        end as views_delta
    from with_previous
)

select
    creators.creator_slug,
    videos.video_id,
    videos.channel_id,
    videos.snapshot_date,
    videos.video_title,
    videos.published_at,
    videos.duration_seconds,
    videos.view_count,
    videos.like_count,
    videos.comment_count,
    videos.is_live,
    videos.views_delta,
    -- Null when likes are hidden (a rate without likes would not be comparable) or while the
    -- video is live. Disabled comments count as zero comments.
    case
        when not videos.is_live
            then (videos.like_count + coalesce(videos.comment_count, 0))
                / nullif(videos.view_count, 0)
    end as engagement_rate,
    videos.hours_since_publish,
    -- Views gained per hour over the last day. For a video published since the previous run
    -- there is no earlier snapshot, so every view it has was gained since publishing.
    case
        when videos.views_delta is not null
            then videos.views_delta
                / nullif(date_diff('second', videos.previous_ingested_at, videos.ingested_at) / 3600.0, 0)
        when videos.previous_snapshot_date is null and videos.hours_since_publish <= 24
            then videos.view_count / nullif(videos.hours_since_publish, 0)
    end as viral_velocity,
    videos.ingested_at
from with_deltas as videos
left join {{ ref('dim_creator') }} as creators
    on creators.youtube_channel_id = videos.channel_id
