#!/usr/bin/env python3
"""S3 databases attached by a host on DuckDB's v2 C API. duckdb_v2_instance_attach skips the SQL
planner, whose hook (PlanDifferential) otherwise keeps DuckDB's remote-file handling away from
differential:s3:// paths, and passes every S3 option as text. The official httpfs extension is never
available here. Requires the disposable MinIO bucket initialized by minio.py."""
import json
from pathlib import Path
import sys
from evidence import evidence_path
from paths import EXTENSION
from stock_capi_v2 import Error, Host

endpoint, base = sys.argv[1:]
base = Path(base) / 'capi-v2'
base.mkdir()
LOCATION = 's3://differential-sdk-test/capi-v2-test/'
S3 = {'ENDPOINT': endpoint, 'PATH_STYLE': 'true', 'ALLOW_HTTP': 'true', 'MAX_REQUESTS': '4'}
S3_SQL = ', '.join(f"{name} '{value}'" for name, value in S3.items())
results = []


def passed(name):
    results.append(name)
    print('PASS', name, flush=True)


def host(repository):
    started = Host(autoinstall_known_extensions='false', autoload_known_extensions='false')
    try:
        conn = started.connect()
        started.query(conn, f"SET extension_directories=['{base / 'empty-extensions'}']; LOAD '{EXTENSION}';"
                            f"SET differential_repository='{base / repository}';")
        return started, conn
    except BaseException:
        started.close()
        raise


def refused(expected, app, conn, path, options):
    """The same error from instance_attach and from SQL."""
    clause = ', '.join(f"{name} '{value}'" for name, value in options.items())
    for attempt in (lambda: app.attach(path, 'refused', options),
                    lambda: app.query(conn, f"ATTACH '{path}' AS refused ({clause});")):
        try:
            attempt()
        except Error as error:
            assert expected in str(error), (path, str(error))
        else:
            raise AssertionError(f'{path} was attached')


app, conn = host('writer')
with app:
    app.attach('differential:sales', 'sales', {'DATA_PATH': LOCATION, **S3}, default=True)
    writer = app.connect()
    app.query(writer, "CREATE TABLE t AS SELECT range AS v FROM range(50000);")
    created = app.query(writer, "SELECT export_state, export_locator FROM differential_create_snapshot('sales');")
    assert created[0][0] == 'complete' and created[0][1].startswith('descriptors/'), created
    app.query(writer, "CALL differential_create_branch('sales', 'dev'); DELETE FROM t WHERE v >= 10;"
                      "CALL differential_create_snapshot('sales');")
    refused('the data path cannot change', app, conn, 'differential:sales',
            {'DATA_PATH': LOCATION + 'elsewhere/', **S3})
passed('instance_attach creates a database on S3 from text options; snapshots are exported')

descriptor = LOCATION + created[0][1]
head = LOCATION + 'heads/sales'
# Fresh repositories: nothing but S3 knows these databases. SQL and instance_attach read the same.
paths = [('differential:' + head, {}, '10'), ('differential:' + head + '/dev', {}, '50000'),
         ('differential:' + descriptor, {}, '50000'), (head, {'TYPE': 'differential'}, '10'),
         (descriptor, {'TYPE': 'differential'}, '50000'),
         ('differential:' + head, {'FOLLOW': 'true', 'FOLLOW_INTERVAL': '1'}, '10')]
for index, (path, extra, count) in enumerate(paths):
    clause = ''.join(f", {name} '{value}'" for name, value in extra.items())
    for mode in ('attach', 'sql'):
        app, conn = host(f'reader-{index}-{mode}')
        with app:
            if mode == 'attach':
                app.attach(path, 'remote', {**S3, **extra})
            else:
                app.query(conn, f"ATTACH '{path}' AS remote ({S3_SQL}{clause});")
            assert app.query(conn, 'SELECT count(*) FROM remote.t;') == [(count,)], (path, mode)
            assert app.query(conn, "SELECT readonly FROM duckdb_databases() WHERE database_name = 'remote';") == [('true',)]
            assert app.query(conn, "SELECT count(*) FROM duckdb_extensions() WHERE extension_name = 'httpfs' AND loaded;") == [('0',)]
            app.detach('remote')
passed('heads, branches, descriptors and followers attach read-only with both path forms, without httpfs')

app, conn = host('errors')
with app:
    refused('not_found', app, conn, f'differential:{LOCATION}heads/absent', S3)
    refused('FOLLOW needs a branch path', app, conn, 'differential:' + descriptor, {**S3, 'FOLLOW': 'true'})
    refused('An export attachment takes only', app, conn, 'differential:' + head, {**S3, 'BRANCH': 'dev'})
    app.attach('differential:' + head, 'remote', S3)
    assert app.query(conn, 'SELECT count(*) FROM remote.t;') == [('10',)]
passed('missing heads and invalid combinations are refused as in SQL; the instance stays usable')

evidence_path('s3-capi-v2.json').write_text(json.dumps(
    {'status': 'passed', 'endpoint': 'disposable pinned MinIO', 'cases': results}, indent=2) + '\n')
