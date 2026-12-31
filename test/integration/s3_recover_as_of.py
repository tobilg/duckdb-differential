#!/usr/bin/env python3
"""differential_recover_branch(as_of => ...) against the disposable MinIO bucket initialized by minio.py.

Recovers a shipped branch as of the moment after every acknowledged commit, across chains and a
failover of the writer. Then follows the history through remote collection: a condemned state is still
recovered and stays readable once its data is deleted, whether or not the repository knew of the
condemnation before, a deleted one is refused (never replaced by an
older state), and an interrupted collection leaves no chain that looks whole."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from evidence import evidence_path
from minio_server import get_object
from paths import EXTENSION
from stock_capi import Host

if sys.argv[1] == 'collect':
    # A child process: one collection, perhaps killed by a failpoint.
    _, _, repository, sql = sys.argv
    host = Host()
    conn = host.connect()
    host.query(conn, f"LOAD '{EXTENSION}'")
    host.query(conn, f"SET differential_repository = '{repository}'")
    print(host.query(conn, sql), flush=True)
    os._exit(0)

endpoint, base = sys.argv[1:]
base = Path(base) / 'recover-as-of'
base.mkdir()
LOCATION = 's3://differential-sdk-test/as-of-test/'
S3 = f"ENDPOINT '{endpoint}', PATH_STYLE true, ALLOW_HTTP true"
S3_ARGS = f"endpoint => '{endpoint}', path_style => true, allow_http => true"
PAD = "repeat(md5(i::VARCHAR), 4)"
results, copies = [], 0


def passed(name):
    results.append(name)
    print('PASS', name, flush=True)


def open_host(repository):
    host = Host()
    conn = host.connect()
    host.query(conn, f"LOAD '{EXTENSION}'")
    host.query(conn, f"SET differential_repository = '{base / repository}'")
    host.query(conn, "SET TimeZone = 'UTC'")
    return host, lambda sql: host.query(conn, sql)


def recover(q, name, as_of, extra='', column='shipped_epoch'):
    return q(f"SELECT {column} FROM differential_recover_branch('{LOCATION}heads/sales/main', '{name}', "
             f"as_of => make_timestamptz({as_of}), {S3_ARGS}{extra})")


def fails(q, name, as_of, error, extra=''):
    try:
        recover(q, name, as_of, extra)
    except RuntimeError as e:
        assert error in str(e), (error, e)
        return str(e)
    raise AssertionError(f'recovered as of {as_of}')


def state(q, name):
    q(f"ATTACH 'differential:{name}' AS {name}")
    out = [q(f"SELECT {x} FROM {name}.t") for x in ('count(*)', 'sum(i)::BIGINT', 'sum(length(pad))::BIGINT')]
    q(f"DETACH {name}")
    return out


def check(q, at):
    """The state after a commit, recovered into its own database."""
    global copies
    copies += 1
    recover(q, f'r{copies}', at[0])
    assert state(q, f'r{copies}') == at[1], (at, state(q, f'r{copies}'))
    return f'r{copies}'


def now():
    return time.time_ns() // 1000


def write(q, history, statements):
    for sql in statements:
        q(sql)
        history.append((now(), [q(f"SELECT {x} FROM s.t")
                                for x in ('count(*)', 'sum(i)::BIGINT', 'sum(length(pad))::BIGINT')]))
        time.sleep(.005)


before, history = now(), []
host, q = open_host('writer')
q(f"ATTACH 'differential:sales' AS s (DATA_PATH '{LOCATION}', {S3}, SHIP_WAL 'sync')")
q("CREATE TABLE s.t (i BIGINT, pad VARCHAR)")
for n in range(4):
    write(q, history, [f"INSERT INTO s.t SELECT i, {PAD} FROM range({n * 1000000}, {n * 1000000 + 150000}) r(i)",
                       f"INSERT INTO s.t VALUES ({n}, 'one')", f"DELETE FROM s.t WHERE i % 7 = {n}", 'CHECKPOINT s'])
write(q, history, [f"INSERT INTO s.t VALUES ({n}, 'last')" for n in range(3)])
chains = q("SELECT shipped_chain FROM differential_branches('sales')")
assert chains >= 5, chains
q('DETACH s')
host.close()

host, q = open_host('recovered')
for at in history:
    check(q, at)
passed(f'{len(history)} states of {chains} chains recovered, each as of the moment after its commit')
recover(q, 'latest', now() + 10**9)
assert state(q, 'latest') == history[-1][1]
assert recover(q, 'timed', history[5][0], column=f'shipped_at <= make_timestamptz({history[5][0]}) AND '
                                                  f'shipped_at > make_timestamptz({history[4][0]})')
passed('a time after the last commit recovers the newest state; shipped_at tells when a state was shipped')
message = fails(q, 'early', before, 'has no shipped state as of')
assert 'the earliest one still in S3 is from 20' in message, message
fails(q, 'same', history[3][0], 'cannot be combined', ', same_identity => true')
passed('a time before the first commit and same_identity are refused')

# Another host takes over the writer; a time before or after that finds its state all the same.
over, w = open_host('failover')
w(f"SELECT shipped_epoch FROM differential_recover_branch('{LOCATION}heads/sales/main', 'sales', "
  f"same_identity => true, {S3_ARGS})")
w("ATTACH 'differential:sales' AS s (SHIP_WAL 'sync')")
taken = len(history)
write(w, history, ["INSERT INTO s.t VALUES (100, 'after')", "DELETE FROM s.t WHERE i % 5 = 0", 'CHECKPOINT s',
                   "INSERT INTO s.t VALUES (101, 'end')"])
for at in history[taken - 2:]:
    check(q, at)
passed('states from before and after a failover of the writer recovered')

# Two phases of remote collection. The cutoff is the present: nothing here is kept for its age.
collect = (f"SELECT deleted_objects FROM differential_cleanup_remote_files('{LOCATION}', "
           f"older_than => TIMESTAMPTZ '2999-01-01', {S3_ARGS})")


def collection(code=0, **env):
    r = subprocess.run([sys.executable, __file__, 'collect', str(base / 'collector'), collect], text=True,
                       capture_output=True, env=dict(os.environ, **env), timeout=300,
                       cwd=Path(__file__).parent)
    assert r.returncode == code, (r.returncode, r.stdout, r.stderr)
    return int(r.stdout) if code == 0 else None


# In records of a few keys: whatever cutoff falls between them, a chain loses its first epoch first.
assert collection(DIFFERENTIAL_TEST_RECORD_KEYS='3') == 0
connection = sqlite3.connect(f"file:{base / 'collector' / 'engine.sqlite'}?mode=ro", uri=True)
records = [key for key, in connection.execute('SELECT key FROM remote_gc_records ORDER BY key')]
connection.close()
order = []  # 0: a first epoch, 1: another epoch, 2: descriptors, index pages and packs
for record in records:  # named by time
    for key in get_object(endpoint, os.environ, 'differential-sdk-test', f'as-of-test/{record}').decode().split()[1:]:
        order.append(2 if '/log/' not in key else 0 if key.endswith('/9999999999') else 1)
assert len(records) > 5 and set(order) == {0, 1, 2} and order == sorted(order), (len(records), order)
passed('first epochs are condemned before the other epochs, and epochs before their bases')
condemned = [(check(q, at), at) for at in history[:taken:3]]
passed(f'{len(condemned)} condemned states recovered')
# A repository that knows the condemnation records before it recovers.
informed, k = open_host('informed')
k(f"SELECT count(*) FROM differential_cleanup_remote_files('{LOCATION}', dry_run => true, {S3_ARGS})")
known = [(check(k, at), at) for at in history[1:taken:3]]
informed.close()
# The second one dies after deleting the first epochs of the superseded chains, before their other objects.
collection(code=86, DIFFERENTIAL_CONTROL_CRASH='collected_first_epochs')
for at in history[:taken:4]:
    fails(q, 'gone', at[0], 'has no shipped state as of')
passed('after an interrupted collection no partly deleted chain is taken for an earlier state')
assert collection() > 0
host.close()
host, q = open_host('recovered')
for name, at in condemned:
    assert state(q, name) == at[1], (name, at)
passed('databases recovered from condemned states stay readable after their data was deleted')
informed, k = open_host('informed')
for name, at in known:
    assert state(k, name) == at[1], (name, at)
informed.close()
passed('also in a repository that knew of the condemnation before it recovered them')
for at in history[:taken:4]:
    fails(q, 'gone', at[0], 'the earliest one still in S3 is from')
check(q, history[-1])
assert w('SELECT count(*) FROM s.t') == history[-1][1][0]
passed('deleted states are refused; the newest state and the writer are untouched')
over.close()
host.close()
evidence_path('s3-recover-as-of.json').write_text(json.dumps({'passed': results}, indent=2) + '\n')
