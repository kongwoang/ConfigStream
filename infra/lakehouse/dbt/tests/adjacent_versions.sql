select d.diff_id
from {{ source('silver', 'diffs') }} d
left join {{ source('silver', 'snapshots') }} a on d.old_snapshot_id = a.snapshot_id
left join {{ source('silver', 'snapshots') }} b on d.new_snapshot_id = b.snapshot_id
where a.snapshot_id is null or b.snapshot_id is null
   or a.asset_id is distinct from d.asset_id or b.asset_id is distinct from d.asset_id
   or b.version is null or b.version is distinct from a.version + 1
