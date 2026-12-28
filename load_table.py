"""Load one table's gzipped CSV files into the lake.

Each `.gz` object is read by one task on one core. Nothing here repartitions,
sorts or joins — the read streams straight into the Parquet writer and the job
never shuffles. The README's "Gzip decides the sizing, and nothing else does"
says what that means for the cluster and why `inferSchema` stays off.

Every column loads as a string, for the reasons the README's "Everything loads
as a string" gives.

The catalog table is not created here. It is deployed by Terraform, and this job
fails if it is absent — see `check_catalog`.
"""

import datetime as dt
import logging
import sys

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as sf
from pyspark.sql import types as st

import schemas

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger(__name__)

MAX_RECORDS_PER_FILE = 10_000_000
"""Rolls a task's output into several Parquet files instead of one. A 22 GB CSV
otherwise becomes one multi-gigabyte object, because one input file is one task
and one task writes one file per partition. This rolls without a shuffle, which
`repartition` would not."""

RESTORE_TABLE = (
    'Run terraform apply from infra/ to restore the declared table, or update schemas.py and '
    'infra/catalog.tf together if the change was intended.'
)
"""The remedy every drifted-table error ends with."""


class CatalogTableMissing(RuntimeError):
    """The catalog table this run loads does not exist."""


class CatalogDrift(ValueError):
    """The catalog table's columns or partition keys disagree with `schemas`.

    Attributes:
        catalog: What the catalog holds, in its order.
        expected: What `schemas` declares, in its order.
    """

    def __init__(self, message: str, catalog: tuple[str, ...], expected: tuple[str, ...]):
        super().__init__(message)
        self.catalog = catalog
        self.expected = expected


def build_session(app: str) -> SparkSession:
    """Return the session, configured for a shuffle-free partition replace.

    Glue builds a session before this script runs, so this attaches settings to
    the existing one rather than creating a second.

    Args:
        app: Application name, surfaced in the Spark UI and the run listing.

    Returns:
        The active session.
    """
    spark = SparkSession.builder.appName(app).getOrCreate()
    # Static overwrite deletes the whole table path before writing, so a failed
    # run leaves an empty table and a reader mid-run sees a partial one. Dynamic
    # replaces only the partitions the frame actually contains.
    spark.conf.set('spark.sql.sources.partitionOverwriteMode', 'dynamic')
    spark.conf.set('spark.sql.files.maxRecordsPerFile', str(MAX_RECORDS_PER_FILE))
    return spark


def read_schema(table: schemas.Table) -> st.StructType:
    """Build the read schema for a table.

    Args:
        table: The table being loaded.

    Returns:
        Every vendor column as a nullable string, followed by the corrupt-record
        column. Spark requires that column to be present in the schema when
        `columnNameOfCorruptRecord` is set.
    """
    return st.StructType([st.StructField(name, st.StringType(), nullable=True) for name in table.catalog_columns])


def check_catalog(glue, database: str, table: schemas.Table) -> str:
    """Return the catalog table's S3 location, once it exists and matches the contract.

    A missing table is an infrastructure fault, not a data fault, and creating it
    here would turn a wrong `--database` into a run that silently succeeds
    against a table nobody reads. Every run afterwards would also succeed, and
    the real table would go stale with nothing showing red.

    Args:
        glue: A Glue client.
        database: Catalog database holding the table.
        table: The table being loaded.

    Returns:
        The table root in S3. `register_partition` names no location, so the
        catalog places each partition under this root. Parquet written anywhere
        else would leave readers an empty partition.

    Raises:
        CatalogTableMissing: If the table does not exist.
        CatalogDrift: If its columns or partition keys disagree with `schemas`.
    """
    try:
        live = glue.get_table(DatabaseName=database, Name=table.name)['Table']
    except glue.exceptions.EntityNotFoundException as err:
        raise CatalogTableMissing(
            f'Catalog table {database}.{table.name} does not exist.\n'
            f'This job will not create it. Either --database is wrong, or the table '
            f'was dropped and that is an incident. Run terraform apply from infra/ to '
            f'create the declared table.'
        ) from err

    live_columns = tuple(column['Name'] for column in live['StorageDescriptor']['Columns'])
    if live_columns != table.catalog_columns:
        raise CatalogDrift(
            f'Catalog table {database}.{table.name} does not match schemas.py.\n'
            f'  catalog:    {live_columns}\n'
            f'  schemas.py: {table.catalog_columns}\n'
            f'{RESTORE_TABLE}',
            catalog=live_columns,
            expected=table.catalog_columns,
        )

    live_partitions = tuple(key['Name'] for key in live.get('PartitionKeys', ()))
    if live_partitions != (schemas.PARTITION_COLUMN,):
        raise CatalogDrift(
            f'Catalog table {database}.{table.name} is partitioned by {live_partitions}, '
            f'expected ({schemas.PARTITION_COLUMN!r},). {RESTORE_TABLE}',
            catalog=live_partitions,
            expected=(schemas.PARTITION_COLUMN,),
        )

    return live['StorageDescriptor']['Location']


def read_csv(spark: SparkSession, table: schemas.Table, path: str) -> DataFrame:
    """Read one table's gzipped CSV objects.

    Args:
        spark: Active session.
        table: The table being loaded.
        path: Glob resolving to this table's objects.

    Returns:
        Every column as a string, plus the corrupt-record column.
    """
    log.info(f'reading {path}')
    return spark.read.schema(read_schema(table)).options(**schemas.CSV_OPTIONS).csv(path)


def write_partition(frame: DataFrame, location: str, load_date: str) -> None:
    """Write the frame into one date partition, replacing it if present.

    The partition column is a literal, so every task writes into the same
    directory and no shuffle is introduced.

    Args:
        frame: Rows to write.
        location: Table root in S3.
        load_date: Partition value for this run.
    """
    log.info(f'writing {location} partition {schemas.PARTITION_COLUMN}={load_date}')
    frame.withColumn(schemas.PARTITION_COLUMN, sf.lit(load_date)).write.mode('overwrite').partitionBy(schemas.PARTITION_COLUMN).parquet(
        location
    )


def quote_identifier(name: str) -> str:
    """Write a name as a backtick-quoted Spark SQL identifier.

    The name comes from a job argument or `schemas`, so it may hold any
    character. Inside backticks Spark reads a doubled backtick as one, and
    nothing else as syntax.

    Args:
        name: A database or table name.

    Returns:
        The name, quoted for an identifier position in Spark SQL.
    """
    return '`' + name.replace('`', '``') + '`'


def register_partition(spark: SparkSession, database: str, table: schemas.Table, load_date: str) -> None:
    """Make the new partition visible to the catalog.

    `IF NOT EXISTS` is correct here and is not the pattern `check_catalog`
    rejects. A partition already existing is expected — it is what a retry of the
    same run looks like. A table not existing is not expected, which is why that
    case raises instead.

    Args:
        spark: Active session, wired to the Glue Catalog by `--enable-glue-datacatalog`.
        database: Catalog database holding the table.
        table: The table being loaded.
        load_date: Partition value for this run, as `main` parsed it. Its
            `YYYY-MM-DD` form holds no character a Spark string literal reads
            as syntax.
    """
    target = f'{quote_identifier(database)}.{quote_identifier(table.name)}'
    column = quote_identifier(schemas.PARTITION_COLUMN)
    spark.sql(f"ALTER TABLE {target} ADD IF NOT EXISTS PARTITION ({column}='{load_date}')")


def count_corrupt(spark: SparkSession, location: str, load_date: str) -> int:
    """Count rows Spark could not parse, reading back what was just written.

    Counting before the write would mean a second pass over the CSV. Reading the
    Parquet back is one column of a columnar file, and the null count is in the
    footer.

    Args:
        spark: Active session.
        location: Table root in S3.
        load_date: Partition just written.

    Returns:
        Rows carrying raw text in the corrupt-record column.
    """
    written = spark.read.parquet(f'{location}/{schemas.PARTITION_COLUMN}={load_date}/')
    return written.where(sf.col(schemas.CORRUPT_RECORD_COLUMN).isNotNull()).count()


def main() -> None:
    """Load the table named by `--table`.

    Raises:
        ValueError: If `--table` is not in `schemas.TABLES`, if `--load_date` is
            not an ISO date, or if any row failed to parse. A parse failure
            leaves the partition written and the run red. Only a run with the
            same `--load_date` replaces that partition.
    """
    args = getResolvedOptions(sys.argv, ['table', 'load_date', 'source_bucket', 'database'])

    if args['table'] not in schemas.TABLES:
        raise ValueError(f'Unknown table {args["table"]!r}. schemas.TABLES holds: {", ".join(schemas.TABLES)}')

    table = schemas.TABLES[args['table']]

    # The date lands in a partition path and a SQL literal. Its parsed form is
    # the only text either one is given.
    try:
        load_date = dt.date.fromisoformat(args['load_date']).isoformat()
    except ValueError as error:
        raise ValueError(f'--load_date {args["load_date"]!r} is not an ISO date such as 2026-01-31.') from error

    # Before the session and before the read, so a misconfigured run costs
    # seconds rather than the length of the largest file.
    location = check_catalog(boto3.client('glue'), args['database'], table)

    spark = build_session(f'load-{table.name}')
    frame = read_csv(spark, table, f's3://{args["source_bucket"]}/{table.source_glob}')
    write_partition(frame, location, load_date)
    register_partition(spark, args['database'], table, load_date)

    corrupt = count_corrupt(spark, location, load_date)
    if corrupt:
        raise ValueError(
            f'{corrupt} rows in {table.name} did not parse into {len(table.columns)} columns.\n'
            f'Their raw text is in {schemas.CORRUPT_RECORD_COLUMN} of partition '
            f'{schemas.PARTITION_COLUMN}={load_date}. Read a few, fix the cause, rerun.'
        )

    log.info(f'{table.name} loaded into {schemas.PARTITION_COLUMN}={load_date}')


if __name__ == '__main__':
    main()
