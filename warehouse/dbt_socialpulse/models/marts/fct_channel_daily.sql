-- One row per YouTube channel per snapshot_date, with day-over-day and 7-day growth.
with channels as (
    select * from {{ ref('stg_youtube__channels') }}
),

with_previous as (
    select
        *,
        lag(snapshot_date) over by_channel as previous_snapshot_date,
        lag(subscriber_count) over by_channel as previous_subscriber_count,
        lag(view_count) over by_channel as previous_view_count
    from channels
    window by_channel as (partition by channel_id order by snapshot_date)
)

select
    creators.creator_slug,
    current_day.channel_id,
    current_day.snapshot_date,
    current_day.channel_title,
    current_day.subscriber_count,
    current_day.view_count,
    current_day.video_count,
    -- Deltas are only defined against the previous calendar day. If a daily run was missed,
    -- the gap is not silently folded into one day's "growth"; the delta is null instead.
    case
        when date_diff('day', current_day.previous_snapshot_date, current_day.snapshot_date) = 1
            then current_day.subscriber_count - current_day.previous_subscriber_count
    end as subscriber_delta,
    case
        when date_diff('day', current_day.previous_snapshot_date, current_day.snapshot_date) = 1
            then current_day.view_count - current_day.previous_view_count
    end as views_delta,
    current_day.subscriber_count - week_ago.subscriber_count as subscriber_growth_7d,
    (current_day.subscriber_count - week_ago.subscriber_count)
        / nullif(week_ago.subscriber_count, 0) as subscriber_growth_7d_pct,
    current_day.ingested_at
from with_previous as current_day
left join channels as week_ago
    on week_ago.channel_id = current_day.channel_id
    and week_ago.snapshot_date = current_day.snapshot_date - 7
left join {{ ref('dim_creator') }} as creators
    on creators.youtube_channel_id = current_day.channel_id
