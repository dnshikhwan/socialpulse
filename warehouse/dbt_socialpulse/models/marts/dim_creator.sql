-- One row per tracked creator, from the `creators` seed (generated from config/tracked_accounts.yml).
select
    creator_slug,
    display_name,
    youtube_handle,
    youtube_channel_id
from {{ ref('creators') }}
