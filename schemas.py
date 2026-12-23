"""The tables this pipeline loads, and the CSV dialect they arrive in.

This module is the contract. A file's header must match its table's `columns`
exactly and in order, or the run fails before any compute starts.

The catalog is written from this list and compared against it on every load. It
is never read to decide whether a load is valid. The README's "`schemas.py` is
the contract, and the Glue Catalog never is" gives the reasons.

Adding a table is a `Table` below plus the entry in `infra/catalog.tf` that the
README's "Adding a table is two edits, and the fan-out follows" describes. The
Step Functions fan-out reads `TABLES` at runtime, so its width follows on its
own.
"""

from dataclasses import dataclass

PARTITION_COLUMN = 'load_date'
"""Every load writes one partition, named for the UTC date its header check ran. A
rerun on the same UTC day replaces that partition. A rerun on a later day writes a
new one and leaves the earlier one in place."""

CORRUPT_RECORD_COLUMN = '_corrupt_record'
"""Rows Spark could not parse into the declared column count land here with their
raw text. Without this column those rows would be written as all-null and would
be indistinguishable from real sparse rows. Empty on a healthy load."""


@dataclass(frozen=True)
class Table:
    """One vendor table, and the objects that carry it.

    Attributes:
        name: Catalog table name, and the `--table` argument the Glue job takes.
        prefix: Key prefix under the landing bucket, trailing slash included.
        pattern: Glob matching this table's objects beneath `prefix`, in the
            Hadoop syntax Spark resolves, so `*` stops at a `/`.
        columns: The vendor's header, in order. Every column loads as a
            string, for the reasons the README's "Everything loads as a
            string" gives.
    """

    name: str
    prefix: str
    pattern: str
    columns: tuple[str, ...]

    @property
    def source_glob(self) -> str:
        """Key glob for this table's objects, relative to the landing bucket.

        Returns:
            The prefix and pattern joined, so the preflight check and the Spark
            read resolve the same set of objects rather than building the path
            two ways.
        """
        return f'{self.prefix}{self.pattern}'

    @property
    def catalog_columns(self) -> tuple[str, ...]:
        """Data columns of the catalog table, in order.

        Returns:
            The vendor's columns plus the corrupt-record column. The partition
            column is not here — Glue holds partition keys separately from the
            storage descriptor's columns.
        """
        return (*self.columns, CORRUPT_RECORD_COLUMN)


# ---------------------------------------------------------------- the tables

ORDERS = Table(
    name='orders',
    prefix='vendor/orders/',
    pattern='orders_csv*.gz',
    columns=(
        'order_id',
        'customer_id',
        'order_date',
        'status',
        'total_amount',
    ),
)

CUSTOMERS = Table(
    name='customers',
    prefix='vendor/customers/',
    pattern='customers_csv*.gz',
    columns=(
        'customer_id',
        'full_name',
        'email',
        'postal_code',
        'signup_date',
    ),
)

SHIPMENTS = Table(
    name='shipments',
    prefix='vendor/shipments/',
    pattern='shipments_csv*.gz',
    columns=(
        'shipment_id',
        'order_id',
        'carrier',
        'shipped_at',
        'delivered_at',
    ),
)

TABLES = {table.name: table for table in (ORDERS, CUSTOMERS, SHIPMENTS)}


# ---------------------------------------------------------------- the dialect

CSV_OPTIONS = {
    'header': 'true',
    # With the default `true`, Spark ignores the header entirely and maps the
    # schema by position — a reordered file would be loaded with every column
    # silently mislabelled. `false` makes Spark compare the header to the schema
    # and raise. The preflight check is the primary gate; this is the backstop
    # for a file that lands between the check and the read.
    'enforceSchema': 'false',
    'sep': ',',
    'quote': '"',
    # RFC 4180 doubles a quote to escape it. Spark's default is a backslash,
    # which leaves the raw quotes in the value without raising anything. A comma
    # after the embedded quote then splits the field, and the extra column sends
    # the row to CORRUPT_RECORD_COLUMN.
    'escape': '"',
    # Spark's read keeps the spaces around a field, so ` name` in a header fails
    # the enforceSchema comparison. The preflight check reads these two keys and
    # judges a padded header the same way.
    'ignoreLeadingWhiteSpace': 'false',
    'ignoreTrailingWhiteSpace': 'false',
    'encoding': 'UTF-8',
    # `true` switches the parser to whole-file mode, which is far slower and
    # holds a whole file in memory. Only turn it on if the vendor embeds real
    # newlines inside quoted fields.
    'multiLine': 'false',
    # FAILFAST would abandon a twenty-minute read on one bad row. PERMISSIVE
    # keeps going and routes the row to CORRUPT_RECORD_COLUMN, which the job
    # counts after the write and fails on.
    'mode': 'PERMISSIVE',
    'columnNameOfCorruptRecord': CORRUPT_RECORD_COLUMN,
}
"""One vendor, one dialect, so these apply to every table. If a table ever needs
different options, add a field to `Table` at that point rather than in advance."""


def csv_reader_arguments() -> dict:
    """Turn `CSV_OPTIONS` into the matching `csv.reader` arguments.

    The preflight check parses headers with Python's `csv` module, so it reads
    the dialect from here rather than restating it.

    An `escape` equal to `quote` is RFC 4180's doubled quote, which `csv` spells
    as `doublequote`. Any other `escape` is an escape character. `csv` has no
    switch for trailing whitespace, so `ignoreTrailingWhiteSpace` is applied by
    the caller.

    Returns:
        Keyword arguments for `csv.reader`.
    """
    doubled = CSV_OPTIONS['escape'] == CSV_OPTIONS['quote']
    return {
        'delimiter': CSV_OPTIONS['sep'],
        'quotechar': CSV_OPTIONS['quote'],
        'doublequote': doubled,
        'escapechar': None if doubled else CSV_OPTIONS['escape'],
        'skipinitialspace': CSV_OPTIONS['ignoreLeadingWhiteSpace'] == 'true',
    }


HEADER_BYTES = 65536
"""How much of each object the preflight check reads. Gzip is a stream, so the
leading DEFLATE block inflates without the rest of the file — this is one ranged
GET regardless of whether the object is 6 MB or 6 GB. It has to inflate to more
than one header line, which 64 KB does comfortably for any realistic width."""
