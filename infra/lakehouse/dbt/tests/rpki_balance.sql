with daily as (
    select *, lag(active) over (order by day_id) as previous_active
    from {{ ref('rpki_daily') }}
)
select day_id from daily
where day_id not between 1 and 14 or active < 0
   or (day_id = 1 and (added is not null or removed is not null))
   or (day_id > 1 and (added < 0 or removed < 0
       or active is distinct from previous_active + added - removed))
