#!/usr/bin/env python3
"""A host application on DuckDB's v2 C API: LOAD, SQL, and databases attached with
duckdb_v2_instance_attach, which skips the SQL planner (so also PlanDifferential) and passes
every option as text. Disposable repositories only; s3_capi_v2.py covers the S3 paths."""
import json
from pathlib import Path
import tempfile
from evidence import evidence_path
from paths import EXTENSION
from stock_capi_v2 import Error, Host

results = []


def passed(name):
    results.append(name)
    print('PASS', name, flush=True)


def fails(expected, action, *arguments, **options):
    try:
        action(*arguments, **options)
    except Error as error:
        assert expected in str(error), (expected, str(error))
        return error
    raise AssertionError(f'expected an error with {expected!r}')


with tempfile.TemporaryDirectory(prefix='differential-capi-v2-') as tmp:
    repository = Path(tmp) / 'repository'

    def host(path=repository):
        """A loaded extension in an instance without any attached database, and a connection."""
        started = Host()
        try:
            conn = started.connect()
            started.query(conn, f"LOAD '{EXTENSION}'; SET differential_repository='{path}';")
            return started, conn
        except BaseException:
            started.close()
            raise

    app, conn = host()
    with app:
        library = app.version()
        assert app.query(conn, "SELECT count(*) FROM duckdb_databases() WHERE NOT internal;") == [('0',)]
        assert app.query(conn, "SELECT current_setting('differential_repository');") == [(str(repository),)]
        # Binding never opens a repository, resolves an export or registers a provider.
        app.bind(conn, "ATTACH 'differential:s3://unused/heads/sales' AS remote;"
                       "ATTACH 's3://unused/descriptors/invalid' AS remote (TYPE differential);")
        assert app.query(conn, "SELECT status FROM differential_status() WHERE capability='repository_open';") == [('false',)]
        assert not repository.exists()
    passed('LOAD and settings without any attached database; statement_bind of ATTACH opens no repository')

    app, conn = host()
    with app:
        app.query(conn, "ATTACH 'differential:sales' AS sales; CREATE TABLE sales.t AS SELECT 1 AS v;")
        assert app.query(conn, "SELECT snapshot_id FROM differential_create_snapshot('sales', name => 'v1');") == [('1',)]
        app.query(conn, "UPDATE sales.t SET v = 2; CALL differential_create_snapshot('sales'); UPDATE sales.t SET v = 3;")
        assert app.query(conn, "SELECT v, (SELECT v FROM sales.t AT (VERSION => 1)) FROM sales.t;") == [('3', '1')]
        assert app.query(conn, "SELECT snapshot_id, snapshot_name FROM sales.snapshots();") == [('1', 'v1'), ('2', None)]
        app.query(conn, "CALL differential_create_branch('sales', 'dev');")
        assert app.query(conn, "SELECT branch_name FROM sales.branches() ORDER BY 1;") == [('dev',), ('main',)]
        error = fails('[differential:not_found]', app.query, conn,
                      "ATTACH 'differential:absent' AS a (CREATE_IF_NOT_EXISTS false);")
        assert error.code
    passed('SQL through a v2 connection: ATTACH, snapshots, branches, AT, catalog functions and error text')

    app, conn = host()
    with app:
        # The only database of the instance: connections created afterwards use it unqualified.
        app.attach('differential:orders', default=True)
        owner = app.connect()
        assert app.query(owner, "SELECT current_database();") == [('orders',)]
        app.query(owner, "CREATE TABLE t AS SELECT range AS v FROM range(5000);")
        assert app.query(owner, "SELECT count(*), sum(v) FROM t;") == [('5000', '12497500')]
        assert len(app.query(owner, "SELECT v FROM t;")) == 5000  # more than one chunk
        app.query(owner, "BEGIN; DELETE FROM t; ROLLBACK; CALL differential_create_snapshot('orders');")
        assert app.query(owner, "SELECT id FROM current_snapshot();") == [('1',)]
        assert app.query(conn, "SELECT type, path FROM duckdb_databases() WHERE database_name = 'orders';")[0][0] == 'duckdb'
    app, conn = host()
    with app:
        assert app.query(conn, "ATTACH 'differential:orders' AS o; SELECT count(*) FROM o.t;") == [('5000',)]
        app.attach('differential:sales', 'sales')  # created through SQL above
        assert app.query(conn, "SELECT v FROM sales.t;") == [('3',)]
    passed('instance_attach creates and reopens databases, also as the default database; SQL ATTACH reads them')

    app, conn = host()
    with app:
        created = app.query(conn, "SELECT snapshot_time FROM differential_snapshots('sales') WHERE snapshot_id = 1;")[0][0]
        cases = [({'BRANCH': 'dev'}, '2', False), ({'SNAPSHOT_VERSION': '1'}, '1', True),
                 ({'snapshot_name': 'v1'}, '1', True), ({'SNAPSHOT_TIME': '2100-01-01'}, '2', True),
                 ({'READ_ONLY': 'true'}, '2', True), ({'BRANCH': 'dev', 'READ_ONLY': 'true'}, '2', True),
                 ({'TYPE': 'differential', 'CREATE_IF_NOT_EXISTS': 'false', 'SNAPSHOT_VERSION': '2'}, '2', True)]
        for index, (options, value, read_only) in enumerate(cases):
            name = f'a{index}'
            app.attach('sales' if 'TYPE' in options else 'differential:sales', name, options)
            assert app.query(conn, f'SELECT v FROM {name}.t;') == [(value,)], options
            if read_only:
                fails('read-only', app.query, conn, f'INSERT INTO {name}.t VALUES (9);')
            app.detach(name)
        pool = Path(tmp) / 'pool'
        app.attach('differential:pooled', 'pooled', {'DATA_PATH': pool})
        app.query(conn, "CREATE TABLE pooled.t AS SELECT 7 AS v; CALL differential_create_snapshot('pooled');")
        assert any(path.is_file() for path in pool.rglob('*'))
        fails('the data path cannot change', app.attach, 'differential:pooled', 'other', {'DATA_PATH': Path(tmp) / 'else'})
    passed('text options: BRANCH, SNAPSHOT_VERSION/NAME/TIME, READ_ONLY, CREATE_IF_NOT_EXISTS, TYPE and DATA_PATH')

    app, conn = host()
    with app:
        fails('[differential:not_found]', app.attach, 'differential:absent', 'a', {'CREATE_IF_NOT_EXISTS': 'false'})
        fails('Use only one of', app.attach, 'differential:sales', 'a', {'SNAPSHOT_VERSION': '1', 'SNAPSHOT_NAME': 'v1'})
        fails('no_such_option', app.attach, 'differential:sales', 'a', {'NO_SUCH_OPTION': '1'})
        fails('Could not convert string', app.attach, 'differential:sales', 'a', {'SNAPSHOT_VERSION': 'one'})
        fails('SHIP_WAL must be', app.attach, 'differential:sales', 'a', {'SHIP_WAL': 'maybe'})
        assert app.query(conn, "SELECT count(*) FROM duckdb_databases() WHERE NOT internal;") == [('0',)]
        app.attach('differential:sales', 'sales')
        # The branch has one writer: a second attachment is refused either way, and harms nothing.
        fails('[differential:writer_busy]', app.query, conn, "ATTACH 'differential:sales' AS again;")
        fails('[differential:writer_busy]', app.attach, 'differential:sales', 'again')
        app.query(conn, "UPDATE sales.t SET v = 4;")
    passed("failed instance_attach calls report the extension's errors, leave nothing attached and release the branch")

    app, conn = host()
    with app:
        app.attach('differential:sales', 'sales', default=True)
        worker = app.connect()
        app.query(worker, "UPDATE t SET v = 5; CALL differential_create_snapshot('sales');")
        app.detach('sales')  # SQL DETACH would refuse the default database
        fails('', app.query, conn, 'SELECT v FROM sales.t;')
        fails('no database is attached', app.detach, 'sales')
        app.attach('differential:sales', 'again')  # the detach released the branch
        app.set_default('again')
        assert app.query(app.connect(), "SELECT v FROM t;") == [('5',)]
        app.attach('differential:sales', 'dev', {'BRANCH': 'dev'})
        assert app.query(conn, "SELECT a.v, d.v FROM again.t AS a, dev.t AS d;") == [('5', '2')]
    passed('instance_detach closes a default database and releases its branch; set_default selects another')

    unused = Path(tmp) / 'unused'
    app, conn = host(unused)
    with app:
        fails('local_temp_directory_required', app.query, conn, "SET temp_directory = 'diff://spill.tmp';")
        app.set_global('temp_directory', 'diff://spill.tmp')  # no SQL SET, so the planner hook cannot refuse it
        fails('local_temp_directory_required', app.attach, 'differential:sales', 'a')
        assert not unused.exists()
        app.set_global('temp_directory', Path(tmp) / 'spill')
        app.attach('differential:sales', 'a')
    passed('a nonlocal temp_directory set through the config API is refused by instance_attach')

evidence_path('capi-v2.json').write_text(json.dumps(
    {'status': 'passed', 'library_version': library, 'cases': results}, indent=2) + '\n')
