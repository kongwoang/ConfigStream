with versions as (
    select asset_id, count(*) as snapshot_count, max(version) as latest_version
    from {{ source('silver', 'snapshots') }}
    group by asset_id
), changes as (
    select asset_id, count(*) as diff_count, sum(changed) as changed_lines
    from {{ source('silver', 'diffs') }}
    group by asset_id
)
select v.*, coalesce(c.diff_count, 0) as diff_count, coalesce(c.changed_lines, 0) as changed_lines
from versions v left join changes c on v.asset_id = c.asset_id
