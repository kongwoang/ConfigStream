-- Count masks first so the calendar expands patterns, not millions of rows.
with patterns as (
    select day_mask, count(*) as members
    from {{ source('rpki', 'gold') }}
    group by day_mask
), presence as (
    select day_id, day_mask, members,
           bitwise_and(day_mask, bitwise_left_shift(bigint '1', cast(day_id - 1 as integer))) <> 0 as present
    from patterns cross join unnest(sequence(1, 14)) as calendar(day_id)
), transitions as (
    select *, lag(present) over (partition by day_mask order by day_id) as previous
    from presence
)
select day_id,
       sum(if(present, members, 0)) as active,
       if(day_id > 1, sum(if(present and not previous, members, 0))) as added,
       if(day_id > 1, sum(if(previous and not present, members, 0))) as removed
from transitions
group by day_id
