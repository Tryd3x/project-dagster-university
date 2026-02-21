import base64
import json
from pathlib import Path

import dagster as dg
import matplotlib.pyplot as plt
from dagster_duckdb import DuckDBResource

from dagster_essentials.defs.assets import constants
from dagster_essentials.defs.partitions import adhoc_request_partitions


@dg.asset(
    deps=[
        dg.AssetDep("taxi_trips", partition_mapping=dg.AllPartitionMapping()),
        dg.AssetDep("taxi_zones"),
    ],
    partitions_def=adhoc_request_partitions,
    kinds={"python"},
)
def adhoc_request(context: dg.AssetExecutionContext, database: DuckDBResource):
    """
    The response to an request made in the `requests` directory.
    See `requests/README.md` for more information.
    """
    request_key = context.partition_key
    # requests.py -> assets -> defs -> dagster_essentials -> src -> project root
    requests_dir = Path(__file__).resolve().parents[4] / "data" / "requests"
    request_path = requests_dir / f"{request_key}.json"

    if not request_path.is_file():
        raise dg.Failure(
            f"Request file not found for partition '{request_key}': {request_path}"
        )

    with request_path.open("r") as f:
        request_config = json.load(f)

    required_fields = {"borough", "start_date", "end_date"}
    missing_fields = sorted(required_fields - request_config.keys())
    if missing_fields:
        raise dg.Failure(
            f"Request file {request_path} is missing required keys: {missing_fields}"
        )

    # strip the file extension from the filename, and use it as the output filename
    file_path = constants.REQUEST_DESTINATION_TEMPLATE_FILE_PATH.format(request_key)

    # count the number of trips that picked up in a given borough, aggregated by time of day and hour of day
    query = f"""
        select
            date_part('hour', pickup_datetime) as hour_of_day,
            date_part('dayofweek', pickup_datetime) as day_of_week_num,
            case date_part('dayofweek', pickup_datetime)
                when 0 then 'Sunday'
                when 1 then 'Monday'
                when 2 then 'Tuesday'
                when 3 then 'Wednesday'
                when 4 then 'Thursday'
                when 5 then 'Friday'
                when 6 then 'Saturday'
            end as day_of_week,
            count(*) as num_trips
        from trips
        left join zones on trips.pickup_zone_id = zones.zone_id
        where pickup_datetime >= '{request_config["start_date"]}'
        and pickup_datetime < '{request_config["end_date"]}'
        and pickup_zone_id in (
            select zone_id
            from zones
            where borough = '{request_config["borough"]}'
        )
        group by 1, 2
        order by 1, 2 asc
    """

    with database.get_connection() as conn:
        results = conn.execute(query).fetch_df()

    fig, ax = plt.subplots(figsize=(10, 6))

    # Pivot data for stacked bar chart
    results_pivot = results.pivot(
        index="hour_of_day", columns="day_of_week", values="num_trips"
    )
    results_pivot.plot(kind="bar", stacked=True, ax=ax, colormap="viridis")

    ax.set_title(
        "Number of trips by hour of day in "
        f'{request_config["borough"]}, from '
        f'{request_config["start_date"]} to {request_config["end_date"]}'
    )
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Number of Trips")
    ax.legend(title="Day of Week")

    plt.xticks(rotation=45)
    plt.tight_layout()

    plt.savefig(file_path)
    plt.close(fig)

    with open(file_path, "rb") as file:
        image_data = file.read()

    base64_data = base64.b64encode(image_data).decode("utf-8")
    md_content = f"![Image](data:image/jpeg;base64,{base64_data})"

    return dg.MaterializeResult(
        metadata={
            "request_partition": request_key,
            "request_file": str(request_path),
            "preview": dg.MetadataValue.md(md_content),
        }
    )
