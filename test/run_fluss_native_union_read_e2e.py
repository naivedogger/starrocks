#!/usr/bin/env python3
#
# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Validate native Fluss UnionRead semantics against a real StarRocks cluster.

The companion ignored Fluss test ``starrocks_union_read_fixture`` publishes an
environment file containing two real Fluss/Paimon tables:

* an append table with rows 1-3 in the lake snapshot and rows 4-5 in the log;
* a primary-key table with an update, delete, and insert after the lake seam.

This runner verifies lake-only, log-only, UnionRead, seam correctness, and
primary-key merge semantics. It also checks runtime profiles so a Java-reader
fallback cannot make the data assertions pass accidentally.
"""

import argparse
import pathlib
import sys
import time
from typing import Dict, Iterable, List, Sequence, Tuple

try:
    import pymysql
except ImportError as error:
    raise SystemExit(
        "PyMySQL is required. Install test/requirements.txt or add PyMySQL "
        "to an isolated PYTHONPATH."
    ) from error


Row = Tuple[object, ...]

EXPECTED_APPEND_LAKE: List[Row] = [
    (1, "lake-1"),
    (2, "lake-2"),
    (3, "lake-3"),
]
EXPECTED_APPEND_LOG: List[Row] = [
    (4, "tail-4"),
    (5, "tail-5"),
]
EXPECTED_PK_UNION: List[Row] = [
    (1, "tail-new"),
    (3, "lake-keep"),
    (4, "tail-insert"),
]
NATIVE_READER_PROFILE_MARKER = "FlussReader: native-union-read"


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--fixture-env",
        default="/tmp/fluss-sr-native-fixture.env",
        help="environment file published by the Fluss fixture",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9030)
    parser.add_argument("--user", default="root")
    parser.add_argument("--password", default="")
    parser.add_argument(
        "--catalog",
        default="fluss_native_union_read_e2e",
        help="temporary StarRocks external catalog name",
    )
    parser.add_argument(
        "--connect-timeout-seconds",
        type=float,
        default=60,
        help="maximum time to wait for StarRocks SQL readiness",
    )
    parser.add_argument(
        "--profile-timeout-seconds",
        type=float,
        default=30,
        help="maximum time to wait for each runtime profile",
    )
    parser.add_argument(
        "--profile-dir",
        default="/tmp/fluss-sr-native-union-read-profiles",
        help="directory in which successful query profiles are retained",
    )
    parser.add_argument(
        "--keep-catalog",
        action="store_true",
        help="keep the temporary external catalog after validation",
    )
    parser.add_argument(
        "--keep-fixture",
        action="store_true",
        help="do not signal the Fluss fixture to clean up",
    )
    return parser.parse_args()


def read_fixture_environment(path: pathlib.Path) -> Dict[str, str]:
    values: Dict[str, str] = {}
    for line_number, raw_line in enumerate(path.read_text().splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise AssertionError(
                "Malformed fixture environment line {} in {}".format(line_number, path)
            )
        key, value = line.split("=", 1)
        values[key] = value
    required = [
        "FLUSS_BOOTSTRAP_SERVERS",
        "PAIMON_WAREHOUSE",
        "FLUSS_DATABASE",
        "FLUSS_APPEND_TABLE",
        "FLUSS_PK_TABLE",
        "FLUSS_FIXTURE_DONE_FILE",
    ]
    missing = [key for key in required if not values.get(key)]
    if missing:
        raise AssertionError(
            "Fixture environment {} is missing {}".format(path, ", ".join(missing))
        )
    return values


def quote_identifier(identifier: str) -> str:
    return "`{}`".format(identifier.replace("`", "``"))


def table_reference(catalog: str, database: str, table: str) -> str:
    return ".".join(
        quote_identifier(identifier) for identifier in (catalog, database, table)
    )


def connect_with_retry(arguments: argparse.Namespace):
    deadline = time.monotonic() + arguments.connect_timeout_seconds
    last_error = None
    while time.monotonic() < deadline:
        try:
            connection = pymysql.connect(
                host=arguments.host,
                port=arguments.port,
                user=arguments.user,
                password=arguments.password,
                connect_timeout=5,
                read_timeout=60,
                write_timeout=60,
                autocommit=True,
            )
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                if cursor.fetchone() == (1,):
                    return connection
            connection.close()
        except Exception as error:  # pylint: disable=broad-except
            last_error = error
        time.sleep(0.5)
    raise AssertionError(
        "Timed out waiting for StarRocks at {}:{}".format(
            arguments.host, arguments.port
        )
    ) from last_error


def execute(connection, sql: str, parameters: Sequence[object] = ()) -> Tuple[Row, ...]:
    with connection.cursor() as cursor:
        cursor.execute(sql, parameters)
        return tuple(cursor.fetchall())


def execute_profiled_query(connection, sql: str) -> Tuple[Tuple[Row, ...], str]:
    rows = execute(connection, sql)
    query_id_rows = execute(connection, "SELECT last_query_id()")
    if len(query_id_rows) != 1 or len(query_id_rows[0]) != 1:
        raise AssertionError("Unexpected last_query_id() result: {!r}".format(query_id_rows))
    return rows, str(query_id_rows[0][0])


def wait_for_native_profile(
    connection,
    query_id: str,
    timeout_seconds: float,
) -> str:
    deadline = time.monotonic() + timeout_seconds
    last_profile = ""
    last_error = None
    while time.monotonic() < deadline:
        try:
            rows = execute(connection, "SELECT get_query_profile(%s)", (query_id,))
            if rows and rows[0] and rows[0][0]:
                last_profile = str(rows[0][0])
                if NATIVE_READER_PROFILE_MARKER in last_profile:
                    return last_profile
        except Exception as error:  # pylint: disable=broad-except
            last_error = error
        time.sleep(0.2)
    detail = "last profile did not contain {!r}".format(NATIVE_READER_PROFILE_MARKER)
    if last_error is not None:
        detail += "; last profile error: {!r}".format(last_error)
    raise AssertionError(
        "Timed out waiting for native profile {}: {}".format(query_id, detail)
    )


def assert_rows(label: str, actual: Iterable[Row], expected: Iterable[Row]) -> None:
    actual_rows = list(actual)
    expected_rows = list(expected)
    if actual_rows != expected_rows:
        raise AssertionError(
            "{} rows differ\nexpected: {!r}\nactual:   {!r}".format(
                label, expected_rows, actual_rows
            )
        )


def validate_append_union(
    connection,
    catalog: str,
    database: str,
    table: str,
    profile_timeout_seconds: float,
) -> Dict[str, str]:
    references = {
        "append_union": table_reference(catalog, database, table),
        "append_lake": table_reference(catalog, database, table + "$lake"),
        "append_log": table_reference(catalog, database, table + "$rt"),
    }
    profiles: Dict[str, str] = {}
    results: Dict[str, Tuple[Row, ...]] = {}
    for label, reference in references.items():
        rows, query_id = execute_profiled_query(
            connection, "SELECT id, name FROM {} ORDER BY id".format(reference)
        )
        results[label] = rows
        profiles[label] = wait_for_native_profile(
            connection, query_id, profile_timeout_seconds
        )

    expected_union = EXPECTED_APPEND_LAKE + EXPECTED_APPEND_LOG
    assert_rows("append lake-only", results["append_lake"], EXPECTED_APPEND_LAKE)
    assert_rows("append log-only", results["append_log"], EXPECTED_APPEND_LOG)
    assert_rows("append UnionRead", results["append_union"], expected_union)

    lake_ids = {row[0] for row in results["append_lake"]}
    log_ids = {row[0] for row in results["append_log"]}
    if not lake_ids.isdisjoint(log_ids):
        raise AssertionError(
            "Append lake/log seam overlaps on ids {!r}".format(lake_ids & log_ids)
        )
    combined_rows = tuple(
        sorted(results["append_lake"] + results["append_log"], key=lambda row: row[0])
    )
    if combined_rows != results["append_union"]:
        raise AssertionError(
            "Append UnionRead is not exactly lake-only plus bounded log-only\n"
            "lake+log: {!r}\nunion:    {!r}".format(
                combined_rows, results["append_union"]
            )
        )
    if len(results["append_union"]) != len(
        {row[0] for row in results["append_union"]}
    ):
        raise AssertionError("Append UnionRead contains duplicate ids across the seam")

    count_rows = execute(
        connection, "SELECT COUNT(*) FROM {}".format(references["append_union"])
    )
    assert_rows("append UnionRead count", count_rows, [(5,)])
    return profiles


def validate_primary_key_union(
    connection,
    catalog: str,
    database: str,
    table: str,
    profile_timeout_seconds: float,
) -> Dict[str, str]:
    reference = table_reference(catalog, database, table)
    rows, query_id = execute_profiled_query(
        connection, "SELECT id, name FROM {} ORDER BY id".format(reference)
    )
    assert_rows("primary-key UnionRead", rows, EXPECTED_PK_UNION)
    ids = {row[0] for row in rows}
    if 2 in ids:
        raise AssertionError("Primary-key UnionRead retained the post-seam deleted row")
    if (1, "lake-old") in rows:
        raise AssertionError("Primary-key UnionRead retained the pre-seam value after update")
    count_rows = execute(connection, "SELECT COUNT(*) FROM {}".format(reference))
    assert_rows("primary-key UnionRead count", count_rows, [(3,)])
    return {
        "pk_union": wait_for_native_profile(
            connection, query_id, profile_timeout_seconds
        )
    }


def create_catalog(connection, catalog: str, environment: Dict[str, str]) -> None:
    quoted_catalog = quote_identifier(catalog)
    execute(connection, "DROP CATALOG IF EXISTS {}".format(quoted_catalog))
    execute(
        connection,
        """
        CREATE EXTERNAL CATALOG {}
        PROPERTIES (
            "type" = %s,
            "bootstrap.servers" = %s,
            "fluss.native-reader.enabled" = %s,
            "table.datalake.paimon.metastore" = %s,
            "table.datalake.paimon.warehouse" = %s
        )
        """.format(quoted_catalog),
        (
            "fluss",
            environment["FLUSS_BOOTSTRAP_SERVERS"],
            "true",
            "filesystem",
            environment["PAIMON_WAREHOUSE"],
        ),
    )


def save_profiles(profile_directory: pathlib.Path, profiles: Dict[str, str]) -> None:
    profile_directory.mkdir(parents=True, exist_ok=True)
    for label, profile in profiles.items():
        (profile_directory / "{}.txt".format(label)).write_text(profile)


def main() -> int:
    arguments = parse_arguments()
    fixture_env = pathlib.Path(arguments.fixture_env)
    environment = read_fixture_environment(fixture_env)
    done_file = pathlib.Path(environment["FLUSS_FIXTURE_DONE_FILE"])
    connection = None
    catalog_created = False
    try:
        connection = connect_with_retry(arguments)
        execute(connection, "SET enable_profile = true")
        create_catalog(connection, arguments.catalog, environment)
        catalog_created = True

        profiles = validate_append_union(
            connection,
            arguments.catalog,
            environment["FLUSS_DATABASE"],
            environment["FLUSS_APPEND_TABLE"],
            arguments.profile_timeout_seconds,
        )
        profiles.update(
            validate_primary_key_union(
                connection,
                arguments.catalog,
                environment["FLUSS_DATABASE"],
                environment["FLUSS_PK_TABLE"],
                arguments.profile_timeout_seconds,
            )
        )
        save_profiles(pathlib.Path(arguments.profile_dir), profiles)
        print("PASS: append lake-only rows = {!r}".format(EXPECTED_APPEND_LAKE))
        print("PASS: append log-only rows = {!r}".format(EXPECTED_APPEND_LOG))
        print(
            "PASS: append UnionRead equals lake-only + log-only with no seam gap or overlap"
        )
        print(
            "PASS: primary-key UnionRead applied update, delete, and insert = {!r}".format(
                EXPECTED_PK_UNION
            )
        )
        print("PASS: every validated scan used {}".format(NATIVE_READER_PROFILE_MARKER))
        return 0
    finally:
        if connection is not None:
            if catalog_created and not arguments.keep_catalog:
                try:
                    execute(
                        connection,
                        "DROP CATALOG IF EXISTS {}".format(
                            quote_identifier(arguments.catalog)
                        ),
                    )
                except Exception as error:  # pylint: disable=broad-except
                    print(
                        "WARNING: failed to drop temporary catalog: {!r}".format(error),
                        file=sys.stderr,
                    )
            connection.close()
        if not arguments.keep_fixture:
            done_file.parent.mkdir(parents=True, exist_ok=True)
            done_file.touch()


if __name__ == "__main__":
    sys.exit(main())
