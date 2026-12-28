#!/usr/bin/env python3
"""One sync-shipped transaction that changes more than 256 MiB of table data. It moves into the base of
a new chain, and is not sent again in that chain's first epoch. Requires the bucket initialized by
minio.py; keeps about 300 MiB of objects, so it runs in its own disposable provider."""
import json
import os
from pathlib import Path
import subprocess
import sys
from paths import DUCKDB_CLI, EXTENSION

endpoint, base = sys.argv[1:]
base = Path(base) / 'large-transaction'
base.mkdir()
LOCATION = 's3://differential-sdk-test/large-transaction/'
S3 = f"ENDPOINT '{endpoint}', PATH_STYLE true, ALLOW_HTTP true"
S3_ARGS = f"endpoint => '{endpoint}', path_style => true, allow_http => true"
ROWS = 9_000_000  # four incompressible 8-byte columns
CHECK = "SELECT count(*) AS n, sum(a::HUGEINT)::VARCHAR AS a, sum(d::HUGEINT)::VARCHAR AS d FROM db.t;"


def run(repository, sql):
    setup = (f"LOAD '{EXTENSION}'; SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;"
             "SET memory_limit='4GB';")
    r = subprocess.run([DUCKDB_CLI, '-init', '/dev/null', '-unsigned', '-batch', '-bail', '-json'],
                       input=setup + sql, text=True, capture_output=True,
                       env=dict(os.environ, DIFFERENTIAL_STORE_ROOT=str(repository)), timeout=300)
    assert r.returncode == 0, (sql, r.stdout, r.stderr)
    out, text, decoder = [], r.stdout.strip(), json.JSONDecoder()
    while text:
        value, end = decoder.raw_decode(text)
        out.append(value)
        text = text[end:].lstrip()
    return out


# Without a checkpoint at the commit, the row groups and the WAL that references them ship together.
rows = run(base / 'writer', f"""
    ATTACH 'differential:large' AS db (DATA_PATH '{LOCATION}', {S3}, SHIP_WAL 'sync');
    CREATE TABLE db.small AS SELECT 1 AS i;
    SET checkpoint_threshold = '10GB';
    CREATE TABLE db.t AS SELECT hash(i) AS a, hash(i + 1000000007) AS b, hash(i + 2000000011) AS c,
        hash(i + 3000000019) AS d FROM range({ROWS}) r(i);
    {CHECK}
    SELECT value FROM differential_storage_stats() WHERE metric = 'ship_epoch_bytes';""")
expected, epochs = rows[-2], rows[-1][0]['value']
assert expected[0]['n'] == ROWS, expected
assert epochs < 16 * 1024 * 1024, epochs  # the table data went into the base only
rows = run(base / 'recovered', f"""
    SELECT database_name FROM differential_recover_branch('{LOCATION}heads/large/main', 'copy', {S3_ARGS});
    ATTACH 'differential:copy' AS db; {CHECK}""")
assert rows[-1] == expected, (rows[-1], expected)
print(f'PASS a {ROWS * 32 >> 20} MiB transaction ships in sync mode ({epochs >> 10} KiB of epochs) and is recovered', flush=True)
