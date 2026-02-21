import json
from pathlib import Path

import dagster as dg

from dagster_essentials.defs.jobs import adhoc_request_job
from dagster_essentials.defs.partitions import adhoc_request_partitions


@dg.sensor(job=adhoc_request_job)
def adhoc_request_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    # sensors.py -> defs -> dagster_essentials -> src -> project root
    requests_dir = Path(__file__).resolve().parents[3] / "data" / "requests"
    if not requests_dir.is_dir():
        return dg.SensorResult(
            run_requests=[],
            skip_reason=f"Requests directory not found: {requests_dir}",
            cursor=context.cursor,
        )

    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []
    new_partition_keys = set()

    for file_path in requests_dir.glob("*.json"):
        partition_key = file_path.stem
        last_modified = file_path.stat().st_mtime

        current_state[partition_key] = last_modified

        if not context.instance.has_dynamic_partition(
            partitions_def_name=adhoc_request_partitions.name,
            partition_key=partition_key,
        ):
            new_partition_keys.add(partition_key)

        # if the file is new or has been modified since the last run, add it to the request queue
        if (
            partition_key not in previous_state
            or previous_state[partition_key] != last_modified
        ):
            runs_to_request.append(
                dg.RunRequest(
                    run_key=f"adhoc_request_{partition_key}_{last_modified}",
                    partition_key=partition_key,
                )
            )

    dynamic_partition_requests = []
    if new_partition_keys:
        dynamic_partition_requests.append(
            adhoc_request_partitions.build_add_request(sorted(new_partition_keys))
        )

    return dg.SensorResult(
        run_requests=runs_to_request,
        dynamic_partitions_requests=dynamic_partition_requests,
        cursor=json.dumps(current_state),
    )
