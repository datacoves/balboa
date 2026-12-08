#!/usr/bin/env -S uv run
# /// script
# dependencies = [
#   "dlt[snowflake, parquet]==1.32.0",
#   "snowflake-connector-python<5",
#   "enlighten~=1.12.4",
#   "psutil~=6.0.0",
#   "pandas==2.2.2",
#   "pyarrow==24.0.0",
#   "tqdm"
# ]
# ///
"""Loads a CSV file to Snowflake"""
import dlt
import pandas as pd
from utils.datacoves_utils import pipelines_dir, enable_change_tracking, apply_pii_tag

@dlt.resource(write_disposition="replace")
def personal_loans():
    personal_loans = "https://datacoves-sample-data-public.s3.us-west-2.amazonaws.com/PERSONAL_LOANS.csv"
    df = pd.read_csv(personal_loans)
    yield df

@dlt.resource(write_disposition="replace")
def zip_coordinates():
    zip_coordinates = "https://datacoves-sample-data-public.s3.us-west-2.amazonaws.com/ZIP_COORDINATES.csv"
    df = pd.read_csv(zip_coordinates)
    yield df

@dlt.source
def loans_data():
    return [personal_loans(), zip_coordinates()]

if __name__ == "__main__":
    datacoves_snowflake = dlt.destinations.snowflake(
        destination_name="datacoves_snowflake"
    )

    pipeline = dlt.pipeline(
        progress = "log",
        pipeline_name = "loans",
        destination = datacoves_snowflake,
        pipelines_dir = pipelines_dir,

        # dataset_name is the target schema name
        dataset_name="loans"
    )

    # zip_coordinates is also loaded by load/cartage/pipelines/zip_coordinates.yaml, which
    # adds NOT NULL _dlt_id/_dlt_load_id columns that this DataFrame load doesn't fill.
    # Drop and recreate the table so it always matches this load.
    load_info = pipeline.run(
        loans_data().with_resources("zip_coordinates"), refresh="drop_resources"
    )
    print(load_info)

    load_info = pipeline.run(loans_data().with_resources("personal_loans"))
    print(load_info)

    # Apply PII tags to sensitive columns
    apply_pii_tag(pipeline, "personal_loans", ["addr_state", "annual_inc"])

    # Enable CHANGE_TRACKING for Dynamic Table support
    enable_change_tracking(pipeline, ["personal_loans", "zip_coordinates"])
