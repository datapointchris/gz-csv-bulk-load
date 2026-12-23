"""Validate every vendor file's header before any compute starts.

Reads the first `schemas.HEADER_BYTES` of each object and inflates it. Gzip is a
stream, so the leading DEFLATE block decompresses without the rest of the file —
checking a 6 GB object costs one ranged GET.

Every file is checked, not one per table. The failure that reaches the warehouse
otherwise is a vendor changing the header partway through a drop, where the first
file is fine and the fourth is not.

A table's files are the ones the Glue job's read takes in, judged by Hadoop's glob
and Spark's name filter in `spark_reads`. Python's `fnmatch` lets `*` cross a `/`,
so it would check files the read never touches.

The whole report is assembled before anything is raised, so a run with three
broken tables is fixed in one pass rather than three.

Returns the table names for the Step Functions Map to fan out over, and the
`load_date` every table in the run writes into.
"""

import collections
import csv
import datetime as dt
import itertools
import logging
import os
import re
import zlib
from dataclasses import dataclass

import boto3
import botocore.exceptions

import schemas

log = logging.getLogger()
log.setLevel(logging.INFO)

GZIP_WINDOW_BITS = 47
"""`zlib` needs 32 added to the window size to accept a gzip wrapper rather than a
bare DEFLATE stream. 15 is the maximum window; 15 + 32 is the documented idiom."""

CORES_PER_WORKER = {'G.1X': 4, 'G.2X': 8, 'G.4X': 16, 'G.8X': 32}
"""Used only for the sizing line the check logs. The README's "Gzip decides the
sizing, and nothing else does" says why file count against cores is the measure."""


# ---------------------------------------------------------------- pure


def first_line(compressed: bytes) -> bytes:
    """Inflate the head of a gzip stream and return its first line.

    Args:
        compressed: The leading bytes of a gzip object.

    Returns:
        The first line, without its terminator.

    Raises:
        ValueError: If the bytes are not gzip, or if no newline appears in what
            inflated. With no newline the header is wider than the window, and
            `schemas.HEADER_BYTES` needs raising.
    """
    try:
        inflated = zlib.decompressobj(wbits=GZIP_WINDOW_BITS).decompress(compressed)
    except zlib.error as error:
        raise ValueError(f'Not a gzip file. zlib says: {error}') from error
    newline = inflated.find(b'\n')
    if newline == -1:
        raise ValueError(f'No newline in the first {len(compressed)} bytes once inflated. Raise schemas.HEADER_BYTES.')
    return inflated[:newline].rstrip(b'\r')


def parse_header_line(line: bytes) -> tuple[str, ...]:
    """Split a header line into column names, by the dialect the Spark read uses.

    The dialect comes from the same options the Glue job passes to Spark, so a
    quoted, escaped or padded name reads here as Spark's header comparison
    reads it.

    A byte-order mark decodes into the first column name and would fail the
    comparison as `﻿order_id` rather than as a real mismatch, so it is
    stripped here.

    Args:
        line: The raw header line.

    Returns:
        Column names, in file order.
    """
    text = line.decode(schemas.CSV_OPTIONS['encoding']).lstrip('﻿')
    fields = next(csv.reader([text], **schemas.csv_reader_arguments()), [])
    if schemas.CSV_OPTIONS['ignoreTrailingWhiteSpace'] == 'true':
        return tuple(field.rstrip() for field in fields)
    return tuple(fields)


@dataclass(frozen=True)
class Reorder:
    """The first position where a header's order disagrees with the contract.

    Attributes:
        position: Column number, counting from 1.
        found: The name the file has there.
        expected: The name the contract has there.
    """

    position: int
    found: str
    expected: str


@dataclass(frozen=True)
class HeaderMismatch:
    """How a file's header differs from the contract.

    Attributes:
        missing: Contract columns the file lacks, in contract order.
        extra: File columns the contract does not name, in file order.
        duplicated: Names the file carries more than once, in file order.
        reordered: Set only when the names agree and their order does not. A
            positional load would put every column after it in the wrong place.
    """

    missing: tuple[str, ...] = ()
    extra: tuple[str, ...] = ()
    duplicated: tuple[str, ...] = ()
    reordered: Reorder | None = None

    def describe(self) -> str:
        """Render the mismatch for a person to act on.

        Returns:
            One line per kind of difference the file has.
        """
        lines = []
        if self.missing:
            lines.append(f'missing:    {", ".join(self.missing)}')
        if self.extra:
            lines.append(f'extra:      {", ".join(self.extra)}')
        if self.duplicated:
            lines.append(f'duplicated: {", ".join(self.duplicated)}')
        if self.reordered is not None:
            reorder = self.reordered
            lines.append(f'reordered:  column {reorder.position} is {reorder.found!r}, the contract says {reorder.expected!r}')
        return '\n'.join(lines)


def header_mismatch(expected: tuple[str, ...], actual: tuple[str, ...]) -> HeaderMismatch | None:
    """Compare a file's header to the contract.

    Args:
        expected: Column names from `schemas`.
        actual: Column names read from the file.

    Returns:
        Every difference found, or None when the header matches exactly.
    """
    if expected == actual:
        return None

    counts = collections.Counter(actual)
    missing = tuple(column for column in expected if column not in counts)
    extra = tuple(column for column in counts if column not in expected)
    duplicated = tuple(column for column, count in counts.items() if count > 1)
    if missing or extra or duplicated:
        return HeaderMismatch(missing=missing, extra=extra, duplicated=duplicated)

    # Same names, each once, so the two tuples have one length and differ in order.
    for position, (want, got) in enumerate(zip(expected, actual, strict=True), start=1):
        if want != got:
            return HeaderMismatch(reordered=Reorder(position=position, found=got, expected=want))
    return None


@dataclass(frozen=True)
class Sizing:
    """A table's file count against the cores the cluster will offer.

    Attributes:
        files: Objects matched for the table.
        cores: Executor cores, or 0 when the worker type is unknown.
    """

    files: int
    cores: int

    @property
    def idle(self) -> int:
        """Cores with no file to read."""
        return max(self.cores - self.files, 0) if self.cores else 0

    @property
    def queued(self) -> int:
        """Files waiting for a core to free up."""
        return max(self.files - self.cores, 0) if self.cores else 0

    def describe(self, table_name: str) -> str:
        """Render the sizing as one line for the log.

        Args:
            table_name: Table the line is about.

        Returns:
            The file count, the cores, and how many idle or queue.
        """
        if not self.cores:
            return f'{table_name}: {self.files} files, cluster size unknown'
        if self.idle:
            outcome = f'{self.idle} will idle'
        elif self.queued:
            outcome = f'{self.queued} files will queue'
        else:
            outcome = 'matched'
        return f'{table_name}: {self.files} files, {self.cores} cores available — {outcome}'


def cluster_sizing(file_count: int, worker_type: str, workers: int) -> Sizing:
    """Compare a table's file count to the cores the cluster will offer.

    Args:
        file_count: Objects matched for this table.
        worker_type: Glue worker type the job is configured with.
        workers: Total workers, one of which is the driver.

    Returns:
        The file count beside the executor cores.
    """
    return Sizing(files=file_count, cores=(workers - 1) * CORES_PER_WORKER.get(worker_type, 0))


# ---------------------------------------------------------------- what Spark reads


def expand_braces(glob: str) -> list[str]:
    """Expand every `{a,b}` group in a glob into the globs it stands for.

    Hadoop expands a group before it splits the glob on `/`, so a group may hold
    a `/`. Expanding every group first selects the same paths. Nested groups
    expand too, and a brace after `\\` stays literal.

    Args:
        glob: A Hadoop glob.

    Returns:
        Globs with no groups left, which together match what `glob` matches.

    Raises:
        ValueError: If a `{` is never closed.
    """
    depth = 0
    cuts: list[int] = []
    position = 0
    while position < len(glob):
        char = glob[position]
        if char == '\\':
            position += 1
        elif char == '{':
            depth += 1
            if depth == 1:
                cuts = [position]
        elif char == ',' and depth == 1:
            cuts.append(position)
        elif char == '}' and depth:
            depth -= 1
            if depth == 0:
                head, tail = glob[: cuts[0]], glob[position + 1 :]
                cuts.append(position)
                expansions: list[str] = []
                for start, end in itertools.pairwise(cuts):
                    expansions.extend(expand_braces(head + glob[start + 1 : end] + tail))
                return expansions
        position += 1
    if depth:
        raise ValueError(f'Unclosed {{ in glob {glob!r}')
    return [glob]


def component_pattern(component: str) -> re.Pattern[str]:
    """Compile one path component of a Hadoop glob.

    `*` and `?` match within the component, so neither crosses a `/`. `[...]` is
    a character class, negated by a leading `!` or `^`. `\\` makes the next
    character literal.

    Args:
        component: One `/`-free piece of a glob whose groups are expanded.

    Returns:
        A pattern to `fullmatch` against one piece of a key.

    Raises:
        ValueError: If a `[` is never closed, or a `\\` ends the component.
    """
    regex = []
    position = 0
    while position < len(component):
        char = component[position]
        if char == '\\':
            position += 1
            if position == len(component):
                raise ValueError(f'Nothing follows the \\ in glob component {component!r}')
            regex.append(re.escape(component[position]))
        elif char == '*':
            regex.append('.*')
        elif char == '?':
            regex.append('.')
        elif char == '[':
            # A `]` straight after the `[` is a member of the class, not its end.
            close = component.find(']', position + 2)
            if close == -1:
                raise ValueError(f'Unclosed [ in glob component {component!r}')
            members = component[position + 1 : close]
            regex.append(f'[^{members[1:]}]' if members.startswith('!') else f'[{members}]')
            position = close
        else:
            regex.append(re.escape(char))
        position += 1
    return re.compile(''.join(regex), re.DOTALL)


def spark_skips(name: str) -> bool:
    """Say whether Spark leaves a file or directory out of a read by its name.

    A name starting with `_` or `.` is skipped, which drops `_SUCCESS` markers
    and hidden temporary files. So is a name ending `._COPYING_`, a copy still in
    flight. A `_` name holding `=` is a partition directory, and it stays.

    Args:
        name: One piece of a key.

    Returns:
        True when Spark skips it.
    """
    return (name.startswith('_') and '=' not in name) or name.startswith('.') or name.endswith('._COPYING_')


def spark_reads(key: str, glob: str) -> bool:
    """Say whether Spark's read of `glob` takes in the object at `key`.

    Hadoop matches a glob one path component at a time. A match on a directory
    takes in everything beneath it. Spark then drops whatever `spark_skips`
    names: the matched file itself, or any file or directory below a matched
    directory.

    Args:
        key: An object key.
        glob: The glob the Spark read is given, relative to the same bucket.

    Returns:
        True when the read takes the object in.
    """
    if key.endswith('/'):
        # A folder marker. Spark lists it as a directory, and it holds no rows.
        return False
    parts = key.split('/')
    for expanded in expand_braces(glob):
        patterns = [component_pattern(component) for component in expanded.split('/')]
        if len(parts) < len(patterns):
            continue
        if not all(pattern.fullmatch(part) for pattern, part in zip(patterns, parts, strict=False)):
            continue
        filtered = parts[len(patterns) :] or parts[-1:]
        if not any(spark_skips(name) for name in filtered):
            return True
    return False


# ---------------------------------------------------------------- impure


def list_table_objects(s3, bucket: str, table: schemas.Table) -> list[str]:
    """List every object the Glue job's read of one table takes in.

    Args:
        s3: An S3 client.
        bucket: Landing bucket.
        table: The table to list.

    Returns:
        Matching keys, sorted.
    """
    keys: list[str] = []
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=table.prefix):
        keys.extend(item['Key'] for item in page.get('Contents', ()) if spark_reads(item['Key'], table.source_glob))
    return sorted(keys)


def read_header(s3, bucket: str, key: str) -> tuple[str, ...]:
    """Read one object's header without downloading it.

    Args:
        s3: An S3 client.
        bucket: Landing bucket.
        key: Object key.

    Returns:
        Column names, in file order.

    Raises:
        ValueError: If the object holds no header that can be read. Any other
            S3 error passes through, because it says nothing about the file.
    """
    try:
        head = s3.get_object(Bucket=bucket, Key=key, Range=f'bytes=0-{schemas.HEADER_BYTES - 1}')['Body'].read()
    except botocore.exceptions.ClientError as error:
        # A range starting at byte 0 is out of bounds only for an object with no bytes.
        if error.response['Error']['Code'] == 'InvalidRange':
            raise ValueError('The object is empty.') from error
        raise
    try:
        return parse_header_line(first_line(head))
    except csv.Error as error:
        raise ValueError(f'The header line is not CSV: {error}') from error


def check_table(s3, bucket: str, table: schemas.Table) -> tuple[int, list[str], str | None]:
    """Check every file belonging to one table.

    Args:
        s3: An S3 client.
        bucket: Landing bucket.
        table: The table to check.

    Returns:
        The file count, one problem string per bad file, and the `schemas`
        setting those problems say to edit. A table matching no objects is
        itself a problem, because a load of nothing that reports success is
        indistinguishable from a working run. Its problem names the prefix and
        pattern the listing used, and no setting to edit: the drop being absent
        and the prefix or pattern being wrong look the same from the listing.
        A file whose header cannot be read is a problem too, listed with the
        reason, and the files after it are still checked. The setting is None
        when no header disagrees, because editing the columns fixes no
        unreadable file.
    """
    setting = f'schemas.TABLES[{table.name!r}]'
    keys = list_table_objects(s3, bucket, table)
    if not keys:
        return 0, [f'  no objects matched s3://{bucket}/{table.source_glob}, from {setting}.prefix and {setting}.pattern'], None

    problems = []
    setting_to_edit = None
    for key in keys:
        try:
            header = read_header(s3, bucket, key)
        except ValueError as error:
            problems.append(f'  {key}\n      unreadable: {error}')
            continue
        mismatch = header_mismatch(table.columns, header)
        if mismatch is not None:
            indented = mismatch.describe().replace('\n', '\n      ')
            problems.append(f'  {key}\n      {indented}')
            setting_to_edit = f'{setting}.columns'
    return len(keys), problems, setting_to_edit


def handler(event: dict, context: object) -> dict:
    """Check every table, then hand the fan-out its item list.

    Args:
        event: Unused. The tables come from `schemas`, not from the caller, so a
            malformed invocation cannot narrow what gets checked.
        context: Unused Lambda context.

    Returns:
        The table names for the Map, and the `load_date` every table writes into.
        It is the UTC date of this call, so a new run replaces an earlier run's
        partitions only on the same UTC day.

    Raises:
        ValueError: If any file's header disagrees with `schemas` or cannot be
            read, or if any table matched no objects.
    """
    bucket = os.environ['LANDING_BUCKET']
    worker_type = os.environ.get('GLUE_WORKER_TYPE', '')
    workers = int(os.environ.get('GLUE_WORKERS', '0'))
    s3 = boto3.client('s3')

    report = []
    for table in schemas.TABLES.values():
        file_count, problems, setting_to_edit = check_table(s3, bucket, table)
        log.info(cluster_sizing(file_count, worker_type, workers).describe(table.name))
        if problems:
            heading = f'{table.name} — edit {setting_to_edit}' if setting_to_edit else table.name
            report.append(heading + '\n' + '\n'.join(problems))

    if report:
        raise ValueError(f'Header check failed for {len(report)} of {len(schemas.TABLES)} tables.\n\n' + '\n\n'.join(report) + '\n')

    return {
        'tables': list(schemas.TABLES),
        'load_date': dt.datetime.now(dt.UTC).date().isoformat(),
    }
