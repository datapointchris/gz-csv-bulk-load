"""Compute one load's SCD2 change counts from a Glue catalog table and append them to a stats table."""

import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as sf


def compute_load_stats_from_scd2_table(
    scd2_table: DataFrame,
    scd2_table_name: str,
    business_key_columns: list[str],
    load_snapshot_date: str,
) -> DataFrame:
    snapshot_date = sf.to_date(sf.lit(load_snapshot_date))

    row_opened_by_load = sf.col('valid_from') == snapshot_date
    row_closed_by_load = sf.col('valid_to') == snapshot_date
    row_opened_before_load = sf.col('valid_from') < snapshot_date
    row_opened_by_or_before_load = sf.col('valid_from') <= snapshot_date
    row_still_open_after_load = sf.col('valid_to').isNull() | (sf.col('valid_to') > snapshot_date)

    keys_opened_by_load = (
        scd2_table.where(row_opened_by_load).select(*business_key_columns).distinct().withColumn('opened_by_load', sf.lit(True))
    )
    keys_closed_by_load = (
        scd2_table.where(row_closed_by_load).select(*business_key_columns).distinct().withColumn('closed_by_load', sf.lit(True))
    )
    keys_seen_before_load = (
        scd2_table.where(row_opened_before_load).select(*business_key_columns).distinct().withColumn('seen_before_load', sf.lit(True))
    )

    keys_touched_by_load = (
        keys_opened_by_load.join(keys_closed_by_load, business_key_columns, 'full_outer')
        .join(keys_seen_before_load, business_key_columns, 'left')
        .fillna(False, subset=['opened_by_load', 'closed_by_load', 'seen_before_load'])
    )

    key_opened_by_load = sf.col('opened_by_load')
    key_closed_by_load = sf.col('closed_by_load')
    key_seen_before_load = sf.col('seen_before_load')

    key_change_counts = keys_touched_by_load.agg(
        sf.count(sf.when(key_opened_by_load & ~key_closed_by_load & ~key_seen_before_load, 1)).alias('keys_new'),
        sf.count(sf.when(key_opened_by_load & key_closed_by_load, 1)).alias('keys_changed'),
        sf.count(sf.when(~key_opened_by_load & key_closed_by_load, 1)).alias('keys_deleted'),
        sf.count(sf.when(key_opened_by_load & ~key_closed_by_load & key_seen_before_load, 1)).alias('keys_reappeared'),
    )

    row_counts = scd2_table.agg(
        sf.count(sf.when(row_opened_before_load & row_still_open_after_load, 1)).alias('keys_unchanged'),
        sf.count(sf.when(row_opened_by_or_before_load & row_still_open_after_load, 1)).alias('current_rows_after'),
        sf.count(sf.when(row_opened_by_or_before_load, 1)).alias('history_rows_after'),
    )

    return key_change_counts.crossJoin(row_counts).select(
        sf.lit(scd2_table_name).alias('table_name'),
        snapshot_date.alias('snapshot_date'),
        'keys_new',
        'keys_changed',
        'keys_unchanged',
        'keys_deleted',
        'keys_reappeared',
        'current_rows_after',
        'history_rows_after',
        sf.current_timestamp().alias('computed_at'),
    )


def main() -> None:
    job_arguments = getResolvedOptions(
        sys.argv,
        [
            'JOB_NAME',
            'scd2_database',
            'scd2_table',
            'business_key_columns',
            'snapshot_date',
            'stats_database',
            'stats_table',
        ],
    )

    glue_context = GlueContext(SparkContext.getOrCreate())
    job = Job(glue_context)
    job.init(job_arguments['JOB_NAME'], job_arguments)

    scd2_table = glue_context.create_dynamic_frame.from_catalog(
        database=job_arguments['scd2_database'],
        table_name=job_arguments['scd2_table'],
    ).toDF()

    load_stats = compute_load_stats_from_scd2_table(
        scd2_table,
        scd2_table_name=f'{job_arguments["scd2_database"]}.{job_arguments["scd2_table"]}',
        business_key_columns=job_arguments['business_key_columns'].split(','),
        load_snapshot_date=job_arguments['snapshot_date'],
    )

    glue_context.write_dynamic_frame.from_catalog(
        frame=DynamicFrame.fromDF(load_stats, glue_context, 'load_stats'),
        database=job_arguments['stats_database'],
        table_name=job_arguments['stats_table'],
    )

    job.commit()


if __name__ == '__main__':
    main()
