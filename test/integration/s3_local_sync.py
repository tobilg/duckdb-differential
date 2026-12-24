#!/usr/bin/env python3
"""Repositories without local syncs (SET differential_local_sync = false) against a disposable MinIO bucket.

S3 holds the durable copy: writable attachments need SHIP_WAL 'sync'. Writers killed at random moments keep
every acknowledged commit, in the repository and in S3. After a host restart (simulated by the boot identity
in the repository's marker) the repository is refused, whatever happened to its files, and its databases are
recovered from S3. Requires the bucket initialized by minio.py."""
import json
import os
from pathlib import Path
import random
import signal
import sqlite3
import subprocess
import sys
import time
from evidence import evidence_path
from paths import DUCKDB_CLI, EXTENSION, ROOT
from stock_capi import Host

endpoint, base = sys.argv[1:]
base = Path(base) / 'local-sync'
base.mkdir()
LOCATION = 's3://differential-sdk-test/local-sync-test/'
S3 = f"ENDPOINT '{endpoint}', PATH_STYLE true, ALLOW_HTTP true"
S3_ARGS = f"endpoint => '{endpoint}', path_style => true, allow_http => true"
UNSYNCED = 'SET differential_local_sync = false;'
results = []


def passed(name):
    results.append(name)
    print('PASS', name, flush=True)


def run(repository, sql, expected=0):
    setup = (f"LOAD '{EXTENSION}'; SET extension_directories=['{base / 'empty-extensions'}'];"
             "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false;")
    r = subprocess.run([DUCKDB_CLI, '-init', '/dev/null', '-unsigned', '-batch', '-bail', '-json'],
                       input=setup + sql, text=True, capture_output=True,
                       env=dict(os.environ, DIFFERENTIAL_STORE_ROOT=str(repository)), timeout=300)
    assert r.returncode == expected, (sql, r.stdout, r.stderr)
    if expected:
        return r.stderr
    out, text, decoder = [], r.stdout.strip(), json.JSONDecoder()
    while text:
        value, end = decoder.raw_decode(text)
        out.append(value)
        text = text[end:].lstrip()
    return out


def attach(name, alias='d', extra=", SHIP_WAL 'sync'"):
    return f"ATTACH 'differential:{name}' AS {alias} (DATA_PATH '{LOCATION}', {S3}{extra});"


def recover(database, repository, before='', extra=''):
    return run(repository, f"{before} SELECT database_name FROM differential_recover_branch('{LOCATION}heads/{database}/main', "
                           f"'{database}', {S3_ARGS}{extra});")[-1][0]


def format_of(repository):
    connection = sqlite3.connect(repository / 'engine.sqlite')
    try:
        return connection.execute('PRAGMA user_version').fetchone()[0]
    finally:
        connection.close()


def status(repository, before=''):
    return run(repository, before + "SELECT status FROM differential_status() WHERE capability = 'local_sync';")[-1][0]['status']


# The mode is chosen at creation and kept.
one = base / 'one'
run(one, UNSYNCED + attach('one') + "CREATE TABLE d.t AS SELECT 1 AS i;")
assert (one / 'unsynced').exists() and format_of(one) == 3
run(one, "ATTACH 'differential:one' AS d; INSERT INTO d.t VALUES (2);")  # no setting, stored SHIP_WAL
assert run(one, "ATTACH 'differential:one' AS d; SELECT count(*) AS n FROM d.t;")[-1][0]['n'] == 2
assert status(one, "ATTACH 'differential:one' AS d;").startswith('false')
synced = base / 'synced'
run(synced, "ATTACH 'differential:plain' AS p; CREATE TABLE p.t AS SELECT 1 AS i;")
assert not (synced / 'unsynced').exists() and format_of(synced) == 2 and status(synced) == 'true'
assert 'chosen when a repository is created' in run(synced, UNSYNCED + "ATTACH 'differential:plain' AS p;", 1)
assert 'already open' in run(synced, "ATTACH 'differential:plain' AS p;" + UNSYNCED, 1)
assert 'cannot be NULL' in run(synced, "SET differential_local_sync = NULL;", 1)
passed('the mode is chosen when a repository is created; later sessions need no setting')

# Nothing is acknowledged that only the local files hold.
for name, statement in {
        'no shipping': attach('a', extra=''),
        'async': attach('a', extra=", SHIP_WAL 'async'"),
        'local': "ATTACH 'differential:a' AS d;",
        'local pool': f"ATTACH 'differential:a' AS d (DATA_PATH '{base / 'pool'}');",
        'several writers': attach('a', extra=", WRITERS 'shared'")}.items():
    assert "need SHIP_WAL 'sync'" in run(one, statement, 1), name
assert run(one, "SELECT count(*) AS n FROM differential_databases() WHERE database_name = 'a';")[-1][0]['n'] == 0
for mode in ('off', 'async'):
    assert "need SHIP_WAL 'sync'" in run(one, f"ATTACH 'differential:one' AS d (SHIP_WAL '{mode}');", 1)
uri = run(one, "SELECT uri FROM differential_branches('one');")[-1][0]['uri']
assert "SHIP_WAL 'sync'" in run(one, f"ATTACH '{uri}' AS raw (TYPE differential);", 1)
passed("writable attachments without SHIP_WAL 'sync' are refused, before a database is created")

# Processes that create the repository at the same time agree on its mode.
for attempt in range(6):
    raced = base / f'race-{attempt}'
    processes = [subprocess.Popen([DUCKDB_CLI, '-init', '/dev/null', '-unsigned', '-batch', '-bail', '-c',
                                   f"LOAD '{EXTENSION}'; {UNSYNCED if i % 2 else ''} SELECT count(*) FROM differential_databases();"],
                                  env=dict(os.environ, DIFFERENTIAL_STORE_ROOT=str(raced)), text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE) for i in range(6)]
    unsynced = None
    outcomes = [(p.communicate(timeout=60)[1], p.returncode) for p in processes]
    unsynced = (raced / 'unsynced').exists()
    assert format_of(raced) == (3 if unsynced else 2)
    for i, (error, code) in enumerate(outcomes):
        if i % 2 and not unsynced:
            assert code and 'chosen when a repository is created' in error, error
        else:
            assert code == 0, error
passed('concurrent creations agree on one mode')

# A killed writer keeps every acknowledged commit, in its repository and in S3.
WRITER = '''
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from paths import EXTENSION
from stock_capi import Host
host = Host()
c = host.connect()
host.query(c, f"LOAD '{EXTENSION}'")
host.query(c, f"SET differential_repository = '{sys.argv[2]}'")
host.query(c, sys.argv[3])
host.query(c, "CREATE TABLE IF NOT EXISTS d.t (i BIGINT, s VARCHAR)")
i = int(sys.argv[4])
print('ready', flush=True)
while True:
    rows = 60000 if i % 7 == 3 else 1
    host.query(c, f"INSERT INTO d.t SELECT {i}, md5(random()::VARCHAR) FROM range({rows})")
    print(i, flush=True)
    if i % 11 == 5:
        host.query(c, 'CHECKPOINT d')
    i += 1
'''
killed = base / 'killed'
run(killed, UNSYNCED + attach('killed') + "CREATE TABLE d.t (i BIGINT, s VARCHAR);")
CHECK = "SELECT max(i) AS last, count(DISTINCT i) AS n, count(*) AS r FROM d.t;"


def expected_rows(n):
    return sum(60000 if i % 7 == 3 else 1 for i in range(n))


next_value = 0
rounds = int(os.environ.get('DIFFERENTIAL_KILL_ROUNDS', '8'))
for attempt in range(rounds):
    process = subprocess.Popen([sys.executable, '-c', WRITER, str(ROOT / 'test/integration'), str(killed),
                                "ATTACH 'differential:killed' AS d", str(next_value)], text=True, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE)
    assert process.stdout.readline() == 'ready\n', process.stderr.read()
    time.sleep(random.uniform(0.05, 1.5))
    process.send_signal(signal.SIGKILL)
    acknowledged = [int(line) for line in process.stdout.read().splitlines()]
    process.wait()
    process.stderr.close()
    last = acknowledged[-1] if acknowledged else next_value - 1
    # S3 first: opening the repository ships what it holds.
    remote_repository = base / f'killed-recovered-{attempt}'
    recover('killed', remote_repository)
    remote = run(remote_repository, "ATTACH 'differential:killed' AS d;" + CHECK)[-1][0]
    local = run(killed, "ATTACH 'differential:killed' AS d;" + CHECK)[-1][0]
    for found in (remote, local):
        n = found['n']
        assert last + 1 <= n <= last + 2 and (n == 0 or found['last'] == n - 1), (attempt, last, remote, local)
        assert int(found['r'] or 0) == expected_rows(n), (attempt, last, remote, local)
    next_value = local['n']
passed(f'{rounds} writers killed at random moments kept all {next_value} commits, locally and in S3')

# Maintenance works as in any repository.
run(one, attach('managed') + "CREATE TABLE d.t (i INTEGER PRIMARY KEY, v INTEGER); INSERT INTO d.t VALUES (1, 1), (2, 2);"
         "CALL differential_create_snapshot('d'); DETACH d;"
         "CALL differential_create_branch('managed', 'side');"
         "ATTACH 'differential:managed' AS s (BRANCH 'side'); INSERT INTO s.t VALUES (3, 3); CALL differential_create_snapshot('s'); DETACH s;"
         "ATTACH 'differential:managed' AS d; UPDATE d.t SET v = 10 WHERE i = 1; CHECKPOINT d; CALL differential_create_snapshot('d'); DETACH d;"
         "CALL differential_merge_branch('managed', 'main', 'side', 'merged', request_id => 'merge-1');"
         "CALL differential_compact();")
assert int(run(one, "ATTACH 'differential:managed' AS m (BRANCH 'merged'); SELECT sum(v) AS n FROM m.t;")[-1][0]['n']) == 15
passed('snapshots, branches and merges work without local syncs')

# After a restart the repository is refused before SQLite reads a possibly damaged file.
restarted = base / 'restarted'
run(restarted, UNSYNCED + attach('restarted') + "CREATE TABLE d.t AS SELECT range AS i FROM range(100000);")
marker = restarted / 'unsynced'
marker.write_text('differential-unsynced-v1\n00000000-0000-0000-0000-000000000000\n')
for damage in ('none', 'truncated'):
    if damage == 'truncated':
        with open(restarted / 'engine.sqlite', 'r+b') as file:
            file.truncate(5000)
    for sql in ("ATTACH 'differential:restarted' AS d;", "ATTACH 'differential:restarted' AS d (READ_ONLY);",
                "SELECT * FROM differential_databases();", UNSYNCED + "SELECT * FROM differential_databases();"):
        assert 'host_restarted' in run(restarted, sql, 1), (damage, sql)
marker.write_text('')
assert 'corrupt_data' in run(restarted, "SELECT * FROM differential_databases();", 1)
marker.unlink()
assert run(restarted, "SELECT * FROM differential_databases();", 1)
passed('a repository from before a host restart is refused')
replacement = base / 'replacement'
recover('restarted', replacement, UNSYNCED, ', same_identity => true')
run(replacement, "ATTACH 'differential:restarted' AS d (SHIP_WAL 'sync'); INSERT INTO d.t VALUES (-1);")
again = base / 'again'
recover('restarted', again)
assert not (again / 'unsynced').exists()
assert run(again, "ATTACH 'differential:restarted' AS d; SELECT count(*) AS n FROM d.t;")[-1][0]['n'] == 100001
passed('its databases are recovered from S3 and continue in a new repository')

evidence_path('s3-local-sync.json').write_text(json.dumps({'passed': results}, indent=2) + '\n')
