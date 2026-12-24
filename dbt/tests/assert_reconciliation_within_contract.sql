-- warns, never fails: the breach is a finding about the feed, not a pipeline bug
{{ config(severity='warn') }}
select sum(fails_reconciliation)::numeric / nullif(sum(snapshots), 0) as failing_share
from {{ ref('mart_data_quality_hourly') }}
having sum(fails_reconciliation)::numeric / nullif(sum(snapshots), 0) > 0.25
