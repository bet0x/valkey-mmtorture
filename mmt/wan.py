# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Wan mode: 3 multi-master nodes and 1 plain replica in docker, with tc netem on the peer links.

Each container has two networks: <prefix>-cli (clients, host ports HOST_PORT+1..HOST_PORT+4, no netem) and
<prefix>-wan (peer and replica links, netem on the egress of each container). So the client latency shows only the
server side (for example flow control holds), and the WAN cost is on the links between the nodes.

Scenarios: steady, cut, restart, fullsync, flow. Profiles: lan (no netem) or wan. key=value arguments override the
scenario parameters (for example max_lag=2000). Results: summary.json and summary.txt, samples.jsonl and the node logs
in <out>/<scenario>-<profile>-<tag>/, one line in <out>/results.jsonl.
"""
import json
import os
import random
import re
import shlex
import threading
import time

from . import containers, results
from .common import Conn as _Conn, RErr, parse_info, port_free, progress, sh

NODES = ['n1', 'n2', 'n3']
ALL = NODES + ['r1']
IDX = {'n1': 1, 'n2': 2, 'n3': 3, 'r1': 4}
ORIGIN = {'n1': '7f3c1a0e5b2d4c6f8a9b0c1d2e3f405162738495',
          'n2': '1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d',
          'n3': 'c0ffee00d15ea5e0badc0de0123456789abcdef0'}
WAN = {'n1': (50, 10), 'n2': (75, 15), 'n3': (100, 20), 'r1': (50, 10)}
WAN_LOSS = '0.5%'
WAN_RATE = '20mbit'
NETEM = {'loss': WAN_LOSS, 'rate': WAN_RATE, 'jitter': 'yes'}
LOG_BAD = re.compile(r'crashed|ASSERTION|Assertion|panic|divergence|WATCHDOG|Guru|corrupt', re.I)


class Cfg:
    """The names and addresses of one lab (--prefix, --cli-subnet, --wan-subnet, --host-port, --image)."""
    prefix = 'mmtw'
    cli_net = '10.97.1'
    wan_net = '10.97.2'
    host_port = 7890
    image = 'valkey-mm:lab'


C = Cfg()


def plog(msg):
    progress(msg, echo=True)


def cname(n):
    return '%s-%s' % (C.prefix, n)


def net_cli():
    return '%s-cli' % C.prefix


def net_wan():
    return '%s-wan' % C.prefix


def cli_ip(n):
    return '%s.%d' % (C.cli_net, 10 + IDX[n])


def wan_ip(n):
    return '%s.%d' % (C.wan_net, 10 + IDX[n])


def host_port(n):
    return C.host_port + IDX[n]


def Conn(n, timeout=30.0):
    return _Conn('127.0.0.1', host_port(n), timeout)


def q(n, *args, timeout=10):
    c = Conn(n, timeout)
    try:
        return c.cmd(*args)
    finally:
        c.close()


def info(n, section='everything'):
    t = q(n, 'INFO', section)
    if isinstance(t, RErr) or t is None:
        return {}
    return parse_info(t)


def wan_if(n):
    out = sh(['docker', 'exec', cname(n), 'ip', '-o', '-4', 'addr', 'show'], check=True).stdout
    for ln in out.splitlines():
        f = ln.split()
        if f[3].startswith(wan_ip(n) + '/'):
            return f[1].split('@')[0]
    raise RuntimeError('no WAN interface in %s' % n)


def netem_cmd(n, profile, cut=False, dev='<wan-if>'):
    """The tc command of the egress qdisc of the WAN interface of node n: profile lan (none) or wan, or a cut (100%
    loss)."""
    if cut:
        return ['tc', 'qdisc', 'replace', 'dev', dev, 'root', 'netem', 'loss', '100%']
    if profile == 'wan':
        d, j = WAN[n]
        a = containers.netem_args(d, j if NETEM['jitter'] == 'yes' else 0, normal=True, loss=NETEM['loss'],
                                  rate=NETEM['rate'], limit=5000)
        return ['tc', 'qdisc', 'replace', 'dev', dev, 'root', 'netem'] + a
    return ['tc', 'qdisc', 'del', 'dev', dev, 'root']


def netem(n, profile, cut=False):
    a = netem_cmd(n, profile, cut, wan_if(n))
    sh(['docker', 'exec', cname(n)] + a, check=(cut or profile == 'wan'))


def if_bytes(n):
    dev = wan_if(n)
    out = sh(['docker', 'exec', cname(n), 'cat', '/sys/class/net/%s/statistics/tx_bytes' % dev,
              '/sys/class/net/%s/statistics/rx_bytes' % dev], check=True).stdout
    tx, rx = out.split()
    return int(tx), int(rx)


def server_args(n, P):
    a = ['valkey-server', '--port', '6379', '--bind', '0.0.0.0', '--protected-mode', 'no', '--dir', '/data',
         '--save', '3600 1', '--appendonly', 'no', '--enable-debug-command', 'yes', '--repl-timeout',
         str(P['repl_timeout']), '--repl-backlog-size', P['backlog'], '--logfile', '', '--loglevel', 'notice']
    if n == 'r1':
        return a + ['--replicaof', wan_ip('n1'), '6379', '--replica-read-only', 'yes']
    return a + ['--replica-read-only', 'no', '--active-replica', 'yes', '--multi-master', 'yes',
                '--multi-master-origin-id', ORIGIN[n], '--multi-master-no-forward', P['nofwd'],
                '--multi-master-flow-control', P['flow'], '--multi-master-flow-max-lag', str(P['max_lag'])]


def create_cmds(n, P):
    """The docker commands that make the container of node n."""
    return [['docker', 'create', '--name', cname(n), '--hostname', n, '--cap-add', 'NET_ADMIN', '--network',
             net_cli(), '--ip', cli_ip(n), '-p', '127.0.0.1:%d:6379' % host_port(n), C.image] + server_args(n, P),
            ['docker', 'network', 'connect', '--ip', wan_ip(n), net_wan(), cname(n)],
            ['docker', 'start', cname(n)]]


def teardown():
    containers.remove_containers([cname(n) for n in ALL if cname(n) in
                                  sh(['docker', 'ps', '-a', '--format', '{{.Names}}']).stdout.split()])


def networks():
    containers.ensure_network(net_cli(), C.cli_net + '.0/24')
    containers.ensure_network(net_wan(), C.wan_net + '.0/24', internal=True)


def wait_ping(n, t=30):
    t0 = time.time()
    while time.time() - t0 < t:
        try:
            if q(n, 'PING', timeout=2) == 'PONG':
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError('%s does not answer' % n)


def start_node(n, P):
    for c in create_cmds(n, P):
        sh(c, check=True)


def setup(profile, P):
    teardown()
    networks()
    for n in NODES:
        start_node(n, P)
    for n in NODES:
        wait_ping(n)
        netem(n, profile)
    for n in NODES:
        for p in NODES:
            if p != n:
                r = q(n, 'REPLICAOF', 'ADD', wan_ip(p), 6379)
                if r != 'OK':
                    raise RuntimeError('%s REPLICAOF ADD %s: %r' % (n, p, r))
    start_node('r1', P)
    wait_ping('r1')
    netem('r1', profile)
    t = converge(120)
    if t is None:
        raise RuntimeError('setup does not converge')


def state(n):
    """Return (synced, mm_digest, DEBUG DIGEST) of node n; None for an error."""
    try:
        d = info(n, 'multimaster') if n != 'r1' else {}
        dg = q(n, 'DEBUG', 'DIGEST')
        return (d.get('mm_synced', '1') == '1' and d.get('mm_status', 'ok') == 'ok', d.get('mm_digest', ''), dg)
    except (OSError, ConnectionError):
        return None


def converge(limit=300, step=0.1, stable=3):
    """Wait until the 3 MM nodes are synced with equal mm_digest and all 4 nodes have equal DEBUG DIGEST, for
    'stable' polls in a row. Return the seconds until the first of these polls, or None."""
    from .check import groups_equal, wait_converged

    def probe():
        st = {n: state(n) for n in ALL}
        if not all(st.values()) or not all(s[0] for s in st.values()):
            return False, 'not synced %s' % {n: s and s[0] for n, s in st.items()}
        ok, why = groups_equal({n: st[n][1] for n in NODES}, [NODES], 'mm_digest')
        if ok:
            ok, why = groups_equal({n: st[n][2] for n in ALL}, [ALL], 'DEBUG DIGEST')
        return ok, why
    r = wait_converged(probe, limit, need=stable, step=step)
    return round(r['first'], 2) if r['ok'] else None


class Loader(threading.Thread):
    """Write load on one node: a mix of SET, INCRBY, HSET, SADD, ZINCRBY and SET on keys that all nodes write
    (conflicts), at 'rate' commands each second, one command for each round trip. Keeps latencies (ms)."""

    def __init__(self, n, tid, rate, vsize, keys, stop):
        super().__init__(daemon=True)
        self.n, self.tid, self.rate, self.vsize, self.keys, self.stop = n, tid, rate, vsize, keys, stop
        self.lat = []
        self.errs = {}
        self.ok = 0
        self.conn_errs = 0

    def err(self, e):
        k = str(e)[:60]
        self.errs[k] = self.errs.get(k, 0) + 1

    def run(self):
        rnd = random.Random(IDX[self.n] * 1000 + self.tid)
        val = ('%s.%d.' % (self.n, self.tid)).encode() + b'x' * self.vsize
        c = None
        i = 0
        nxt = time.perf_counter()
        while not self.stop.is_set():
            nxt += 1.0 / self.rate
            dt = nxt - time.perf_counter()
            if dt > 0:
                time.sleep(dt)
            elif dt < -1.0:
                nxt = time.perf_counter()
            i += 1
            k = rnd.randrange(self.keys)
            m = i % 6
            if m == 0:
                cmd = ('SET', 'k:%d' % k, val)
            elif m == 1:
                cmd = ('INCRBY', 'c:%d' % (k % 1000), 1)
            elif m == 2:
                cmd = ('HSET', 'h:%d' % (k % 2000), '%s.%d' % (self.n, self.tid), val[:64])
            elif m == 3:
                cmd = ('SADD', 's:%d' % (k % 2000), '%s.%d.%d' % (self.n, self.tid, i % 50))
            elif m == 4:
                cmd = ('ZINCRBY', 'z:%d' % (k % 1000), 1, '%s.%d' % (self.n, k % 20))
            else:
                cmd = ('SET', 'v:%d' % k, val)
            try:
                if c is None:
                    c = Conn(self.n, 15)
                t0 = time.perf_counter()
                r = c.cmd(*cmd)
                self.lat.append((time.time(), (time.perf_counter() - t0) * 1000.0))
                if isinstance(r, RErr):
                    self.err(r)
                else:
                    self.ok += 1
            except (OSError, ConnectionError) as e:
                self.conn_errs += 1
                self.err(type(e).__name__)
                if c:
                    c.close()
                c = None
                time.sleep(0.2)
        if c:
            c.close()


class Sampler(threading.Thread):
    """Each second: INFO of each node (flow control, lags, links) and the WAN bytes of each container."""

    def __init__(self, stop, path):
        super().__init__(daemon=True)
        self.stop, self.path, self.rows = stop, path, []

    def run(self):
        keys = ('mm_flow_holding', 'mm_flow_holds', 'mm_flow_hold_ms', 'mm_flow_link_lag_ms', 'mm_flow_lag_reason',
                'replay_lag_ms', 'mm_peers_connected', 'mm_pending_frames', 'mm_synced', 'mm_status',
                'sync_full', 'sync_partial_ok', 'used_memory', 'mem_clients_normal', 'mem_clients_slaves',
                'master_link_status', 'mm_flow_time_lags', 'mm_flow_size_lags', 'mm_flow_stalls')
        with open(self.path, 'w') as f:
            while not self.stop.is_set():
                row = {'t': round(time.time(), 1)}
                for n in ALL:
                    try:
                        d = info(n)
                        row[n] = {k: d[k] for k in keys if k in d}
                        row[n]['bytes'] = if_bytes(n)
                    except Exception as e:
                        row[n] = {'err': str(e)[:80]}
                self.rows.append(row)
                f.write(json.dumps(row) + '\n')
                f.flush()
                self.stop.wait(1.0)


def pct(v, p):
    if not v:
        return None
    v = sorted(v)
    return round(v[min(len(v) - 1, int(len(v) * p / 100.0))], 2)


def counters():
    d = {'_log': logs(None)[1]}
    for n in ALL:
        try:
            i = info(n)
        except (OSError, ConnectionError):
            continue
        d[n] = {k: int(i.get(k, 0) or 0) for k in ('sync_full', 'sync_partial_ok', 'sync_partial_err',
                                                    'mm_switch_psyncs', 'mm_flow_holds', 'mm_flow_hold_ms',
                                                    'mm_flow_time_lags', 'mm_flow_size_lags', 'mm_flow_stalls',
                                                    'mm_merge_filter_rdbs', 'mm_merge_filtered_keys',
                                                    'mm_merge_filtered_skipped', 'mm_merge_last_ms')
                if str(i.get(k, '0')).lstrip('-').isdigit()}
        d[n]['bytes'] = if_bytes(n)
    return d


def delta(a, b, key):
    """Sum of the counter increase of all nodes. A counter that is lower than before (a restart) counts from 0."""
    t = 0
    for n in b:
        if n == '_log':
            continue
        x, y = a.get(n, {}).get(key, 0), b[n].get(key, 0)
        t += y - x if y >= x else y
    return t


def logs(outdir):
    bad = {}
    full = {}
    for n in ALL:
        t = sh(['docker', 'logs', cname(n)], timeout=120)
        txt = (t.stdout or '') + (t.stderr or '')
        if outdir:
            with open(os.path.join(outdir, '%s.log' % n), 'w') as f:
                f.write(txt)
        bad[n] = [ln for ln in txt.splitlines() if LOG_BAD.search(ln)][:5]
        full[n] = len(re.findall(r'Starting BGSAVE for SYNC|Full resync requested|Starting diskless', txt))
    return bad, full


def run_load(P, dur, events=None):
    """Run the load for 'dur' seconds on the 3 MM nodes. 'events' is a list of (second, function). Return the
    loaders, the sampler and the time of the load stop."""
    stop = threading.Event()
    ls = [Loader(n, t, P['rate'], P['vsize'], P['keys'], stop) for n in NODES for t in range(P['threads'])]
    sstop = threading.Event()
    sm = Sampler(sstop, os.path.join(P['out'], 'samples.jsonl'))
    sm.start()
    for l in ls:
        l.start()
    t0 = time.time()
    for at, fn in sorted(events or [], key=lambda e: e[0]):
        w = t0 + at - time.time()
        if w > 0:
            time.sleep(w)
        fn()
    w = t0 + dur - time.time()
    if w > 0:
        time.sleep(w)
    stop.set()
    for l in ls:
        l.join(20)
    return ls, sm, sstop, time.time()


def summary(ls, t_load, t_stop):
    lat = [x[1] for l in ls for x in l.lat]
    errs = {}
    for l in ls:
        for k, v in l.errs.items():
            errs[k] = errs.get(k, 0) + v
    ok = sum(l.ok for l in ls)
    return {'ops': ok, 'ops_s': round(ok / max(1e-9, t_stop - t_load), 1), 'lat_p50': pct(lat, 50),
            'lat_p99': pct(lat, 99), 'lat_max': round(max(lat), 1) if lat else None,
            'errors': sum(errs.values()), 'error_kinds': errs}


def finish(P, row, ls, sm, sstop, t_load, t_stop, c0):
    row.update(summary(ls, t_load, t_stop))
    row['converge_s'] = converge(P['conv_limit'])
    sstop.set()
    sm.join(5)
    c1 = counters()
    row['full_syncs'] = delta(c0, c1, 'sync_full')
    row['psyncs'] = delta(c0, c1, 'sync_partial_ok')
    row['psync_err'] = delta(c0, c1, 'sync_partial_err')
    row['flow_holds'] = delta(c0, c1, 'mm_flow_holds')
    row['flow_hold_ms'] = delta(c0, c1, 'mm_flow_hold_ms')
    row['flow_time_lags'] = delta(c0, c1, 'mm_flow_time_lags')
    row['flow_stalls'] = delta(c0, c1, 'mm_flow_stalls')
    tx = {n: c1[n]['bytes'][0] - c0[n]['bytes'][0] for n in ALL if n in c1 and n in c0}
    row['wan_tx_kBps'] = {n: round(v / 1024.0 / (t_stop - t_load), 1) for n, v in tx.items()}
    row['wan_tx_kBps_mm_sum'] = round(sum(tx.get(n, 0) for n in NODES) / 1024.0 / (t_stop - t_load), 1)
    row['bytes_per_write'] = round(sum(tx.get(n, 0) for n in NODES) / max(1, row['ops']), 1)
    lags = [int(r[n].get('replay_lag_ms', 0) or 0) for r in sm.rows for n in NODES if 'replay_lag_ms' in r.get(n, {})]
    links = [int(r[n].get('mm_flow_link_lag_ms', 0) or 0) for r in sm.rows for n in NODES
             if str(r.get(n, {}).get('mm_flow_link_lag_ms', 'x')).isdigit()]
    row['replay_lag_ms_max'] = max(lags) if lags else None
    row['link_lag_ms_max'] = max(links) if links else None
    bad, fulls_log = logs(P['out'])
    row['log_bad'] = {n: v for n, v in bad.items() if v}
    row['full_syncs_log'] = {n: fulls_log[n] - c0['_log'].get(n, 0) for n in fulls_log}
    row['digests_equal'] = row['converge_s'] is not None
    return row


def sc_steady(P, row):
    c0 = counters()
    t_load = time.time()
    ls, sm, sstop, t_stop = run_load(P, P['dur'])
    return finish(P, row, ls, sm, sstop, t_load, t_stop, c0)


def sc_cut(P, row):
    marks = {}

    def cut():
        marks['cut'] = time.time()
        netem('n3', P['profile'], cut=True)
        plog('%s: link of n3 cut' % P['name'])

    def heal():
        netem('n3', P['profile'])
        marks['heal'] = time.time()
        plog('%s: link of n3 healed' % P['name'])

    def watch():
        while time.time() - marks['heal'] < 120:
            try:
                i = [info(n, 'multimaster') for n in NODES]
                if all(x.get('mm_peers_connected') == '2' for x in i):
                    marks['links_up'] = time.time()
                    return
            except (OSError, ConnectionError):
                pass
            time.sleep(0.2)

    wt = []

    def heal_and_watch():
        heal()
        t = threading.Thread(target=watch, daemon=True)
        t.start()
        wt.append(t)

    c0 = counters()
    t_load = time.time()
    ls, sm, sstop, t_stop = run_load(P, P['dur'], [(P['cut_at'], cut), (P['cut_at'] + P['cut_s'], heal_and_watch)])
    for t in wt:
        t.join(130)
    row['cut_s'] = P['cut_s']
    row['links_up_after_heal_s'] = round(marks['links_up'] - marks['heal'], 2) if 'links_up' in marks else None
    n3 = [x for l in ls if l.n == 'n3' for x in l.lat if marks['cut'] <= x[0] <= marks['heal']]
    row['n3_writes_during_cut'] = len(n3)
    return finish(P, row, ls, sm, sstop, t_load, t_stop, c0)


def sc_restart(P, row):
    marks = {}

    def restart():
        marks['stop'] = time.time()
        sh(['docker', 'restart', '-t', '30', cname('n2')], check=True, timeout=120)
        marks['start'] = time.time()
        netem('n2', P['profile'])
        wait_ping('n2', 60)
        t0 = time.time()
        while time.time() - t0 < 180:
            try:
                d = info('n2')
                if d.get('mm_peers_connected') == '2' and d.get('mm_synced') == '1' and d.get('mm_ready') == '1':
                    marks['ready'] = time.time()
                    marks['info'] = {k: d.get(k) for k in ('mm_switch_psyncs', 'sync_partial_ok', 'sync_full',
                                                           'mm_restart_repair', 'loading')}
                    break
            except (OSError, ConnectionError):
                pass
            time.sleep(0.1)
        plog('%s: n2 restarted' % P['name'])

    c0 = counters()
    t_load = time.time()
    ls, sm, sstop, t_stop = run_load(P, P['dur'], [(P['restart_at'], restart)])
    row['restart_stop_s'] = round(marks['start'] - marks['stop'], 2)
    row['restart_ready_s'] = round(marks['ready'] - marks['start'], 2) if 'ready' in marks else None
    row['n2_after'] = marks.get('info')
    row = finish(P, row, ls, sm, sstop, t_load, t_stop, c0)
    txt = open(os.path.join(P['out'], 'n2.log')).read()
    row['n2_log_sync'] = sorted(set(re.findall(r'(Partial resynchronization not accepted[^\n]{0,80}|Successful '
                                               r'partial resynchronization[^\n]{0,60}|MM-SWITCH[^\n]{0,80}|'
                                               r'Full resync from primary[^\n]{0,40})', txt)))[:8]
    return row


def preload(P):
    """Write P['preload'] keys of P['pvsize'] bytes, one third on each node, then wait for convergence."""
    t0 = time.time()
    per = P['preload'] // 3
    val = b'p' * P['pvsize']

    def w(n):
        c = Conn(n, 60)
        for s in range(0, per, 1000):
            c.pipe([('SET', 'pre:%s:%d' % (n, i), val) for i in range(s, min(per, s + 1000))])
        c.close()

    ts = [threading.Thread(target=w, args=(n,)) for n in NODES]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    cv = converge(600, step=0.5)
    return round(time.time() - t0, 1), cv


def sync_sum():
    t = 0
    for n in NODES:
        try:
            t += int(info(n, 'stats').get('sync_full', 0))
        except (OSError, ConnectionError):
            pass
    return t


def sc_fullsync(P, row):
    """A full sync with merge while the load runs. mode=overflow: cut the link of n3 for cut_s seconds with a small
    backlog, so the PSYNC after the heal fails. mode=relink: REPLICAOF REMOVE and ADD of the primary upstream of n3.
    Measure the time from the trigger (heal or ADD) until a full sync was served and all nodes are synced again, the
    WAN bytes of the window and the merge log lines (filtered RDB or all keys)."""
    row['preload_s'], row['preload_converge_s'] = preload(P)
    row['dbsize'] = q('n3', 'DBSIZE')
    marks = {}
    mode = P['mode']

    def watch():
        t0 = marks['t']
        while time.time() - t0 < P['conv_limit']:
            try:
                ok = sync_sum() > marks['s0']
                for n in NODES:
                    d = info(n)
                    ok = ok and d.get('mm_synced') == '1' and d.get('mm_peers_connected') == '2' and \
                        d.get('loading') == '0' and d.get('mm_merge_in_progress', '0') == '0'
                if ok:
                    marks['done'] = time.time()
                    marks['b1'] = {n: if_bytes(n) for n in NODES}
                    return
            except (OSError, ConnectionError):
                pass
            time.sleep(0.2)

    wt = []

    def trigger():
        marks['s0'] = sync_sum()
        marks['b0'] = {n: if_bytes(n) for n in NODES}
        marks['t'] = time.time()
        if mode == 'relink':
            host = info('n3', 'replication').get('master_host')
            r1 = q('n3', 'REPLICAOF', 'REMOVE', host, 6379)
            r2 = q('n3', 'REPLICAOF', 'ADD', host, 6379)
            plog('%s: n3 REPLICAOF REMOVE/ADD %s -> %s %s' % (P['name'], host, r1, r2))
        else:
            netem('n3', P['profile'])
            plog('%s: link of n3 healed after %d s' % (P['name'], P['cut_s']))
        t = threading.Thread(target=watch, daemon=True)
        t.start()
        wt.append(t)

    def cut():
        netem('n3', P['profile'], cut=True)
        plog('%s: link of n3 cut' % P['name'])

    ev = [(P['relink_at'], trigger)] if mode == 'relink' else [(P['cut_at'], cut), (P['cut_at'] + P['cut_s'], trigger)]
    c0 = counters()
    t_load = time.time()
    ls, sm, sstop, t_stop = run_load(P, P['dur'], ev)
    for t in wt:
        t.join(P['conv_limit'] + 10)
    row['mode'] = mode
    row['fullsync_s'] = round(marks['done'] - marks['t'], 2) if 'done' in marks else None
    if 'done' in marks:
        row['window_tx_MB'] = {n: round((marks['b1'][n][0] - marks['b0'][n][0]) / 1048576.0, 2) for n in NODES}
        row['window_rx_MB'] = {n: round((marks['b1'][n][1] - marks['b0'][n][1]) / 1048576.0, 2) for n in NODES}
    row = finish(P, row, ls, sm, sstop, t_load, t_stop, c0)
    pat = re.compile(r'(filtered RDB has[^\n]{0,90}|peer RDB is filtered[^\n]{0,90}|has all keys[^\n]{0,60}|'
                     r'MM merge: [^\n]{0,90}|Done loading RDB[^\n]{0,60}|Streamed RDB transfer[^\n]{0,60}|'
                     r'Full resync requested by replica[^\n]{0,30}|Partial resynchronization not accepted[^\n]{0,50}|'
                     r'Fork CoW[^\n]{0,50}|runs a new process[^\n]{0,30})')
    t_ev = time.strftime('%H:%M:%S', time.gmtime(marks.get('t', t_load)))
    lines = {}
    for n in NODES:
        for ln in open(os.path.join(P['out'], '%s.log' % n)):
            m = re.search(r' (\d\d:\d\d:\d\d)\.\d+ ', ln)
            if m and m.group(1) >= t_ev:
                for x in pat.findall(ln):
                    lines.setdefault(n, []).append(m.group(1) + ' ' + x)
    row['merge_log'] = {n: v[:14] for n, v in lines.items()}
    return row


SCEN = {'steady': sc_steady, 'cut': sc_cut, 'restart': sc_restart, 'fullsync': sc_fullsync, 'flow': sc_steady}
DEFAULTS = {'rate': 250, 'threads': 2, 'vsize': 200, 'keys': 20000, 'dur': 60, 'max_lag': 500, 'flow': 'yes',
            'repl_timeout': 10, 'backlog': '10mb', 'conv_limit': 300, 'cut_at': 15, 'cut_s': 25,
            'restart_at': 15, 'relink_at': 10, 'preload': 300000, 'pvsize': 256, 'nofwd': 'no', 'loss': WAN_LOSS,
            'cap': WAN_RATE, 'jitter': 'yes', 'mode': 'overflow'}
SCEN_DEFAULTS = {'flow': {'rate': 400, 'threads': 4, 'vsize': 1024, 'dur': 60},
                 'fullsync': {'dur': 100, 'backlog': '1mb', 'cut_at': 15, 'cut_s': 40, 'preload': 150000}}


def params(scen, profile, overrides, tag, out):
    P = dict(DEFAULTS)
    P.update(SCEN_DEFAULTS.get(scen, {}))
    for a in overrides:
        if '=' not in a:
            raise ValueError('a scenario parameter must be key=value: %r' % a)
        k, v = a.split('=', 1)
        if k not in DEFAULTS:
            raise ValueError('unknown scenario parameter %r (known: %s)' % (k, ', '.join(sorted(DEFAULTS))))
        P[k] = type(DEFAULTS[k])(v) if not isinstance(DEFAULTS[k], str) else v
    P['profile'] = profile
    P['name'] = '%s-%s-%s' % (scen, profile, tag)
    P['out'] = os.path.join(out, P['name'])
    return P


def scenario_events(scen, P):
    """The timed events of a scenario (seconds after the load start, text), for the dry run."""
    if scen == 'cut':
        return [(P['cut_at'], 'cut the WAN egress of n3 (netem loss 100%)'),
                (P['cut_at'] + P['cut_s'], 'heal n3, watch until all links are up')]
    if scen == 'restart':
        return [(P['restart_at'], 'docker restart -t 30 of n2 (SIGTERM, save, PSYNC)')]
    if scen == 'fullsync':
        pre = 'preload %d keys of %d bytes; ' % (P['preload'], P['pvsize'])
        if P['mode'] == 'relink':
            return [(0, pre + 'then the load'), (P['relink_at'], 'REPLICAOF REMOVE and ADD of the primary of n3')]
        return [(0, pre + 'then the load'), (P['cut_at'], 'cut the WAN egress of n3'),
                (P['cut_at'] + P['cut_s'], 'heal n3: the PSYNC fails (backlog %s), full sync with merge' % P['backlog'])]
    return []


def dry_run(scen, profile, P):
    """Print the plan of the run and check the configuration without a change: docker, the image, the container and
    network names, the subnets, the host ports. Start no container. Return 0 if all checks pass, else 2."""
    print('wan dry run: scenario %s, profile %s, run directory %s' % (scen, profile, P['out']))
    print('parameters: %s' % ' '.join('%s=%s' % (k, P[k]) for k in sorted(P) if k not in ('out', 'name')))
    print('image %s; networks %s (%s.0/24, host ports %d-%d) and %s (%s.0/24, internal)' % (
        C.image, net_cli(), C.cli_net, host_port('n1'), host_port('r1'), net_wan(), C.wan_net))
    for n in ALL:
        print('%s: container %s cli %s wan %s host port 127.0.0.1:%d' % (n, cname(n), cli_ip(n), wan_ip(n),
                                                                          host_port(n)))
        print('    %s' % ' '.join(shlex.quote(x) for x in server_args(n, P)))
        print('    netem: %s' % ' '.join(netem_cmd(n, profile)))
    print('links: n1, n2, n3 REPLICAOF ADD of the 2 others (WAN addresses); r1 --replicaof n1')
    print('load: %d threads x %d ops/s on each of n1, n2, n3 (%d writes/s), values %d bytes, %d keys, %d s' % (
        P['threads'], P['rate'], P['threads'] * P['rate'] * 3, P['vsize'], P['keys'], P['dur']))
    for at, what in scenario_events(scen, P):
        print('event at +%d s: %s' % (at, what))
    print('end: convergence (3 polls in a row, at most %d s), counters, WAN bytes, node logs' % P['conv_limit'])
    probs = []
    ok, ver = containers.docker_ok()
    if not ok:
        probs.append('docker does not answer: %s' % ver)
    else:
        print('check: docker server %s' % ver)
        if not containers.image_exists(C.image):
            probs.append('no image %s (mmtorture.py image --src <valkey tree> --tag %s)' % (C.image, C.image))
        else:
            print('check: image %s, revision %s' % (C.image, containers.image_rev(C.image) or '-'))
        used = [cname(n) for n in ALL if cname(n) in sh(['docker', 'ps', '-a', '--format', '{{.Names}}']).stdout.split()]
        if used:
            probs.append('containers exist (the run removes them): %s' % used)
        subs = containers.network_subnets()
        for nm, sub in ((net_cli(), C.cli_net + '.0/24'), (net_wan(), C.wan_net + '.0/24')):
            other = [o for o, ss in subs.items() if sub in ss and o != nm]
            if other:
                probs.append('subnet %s of %s is in use by network %s' % (sub, nm, other))
            elif nm in subs and sub not in subs[nm]:
                probs.append('network %s exists with subnets %s, not %s' % (nm, subs[nm], sub))
    for n in ALL:
        if not port_free(host_port(n)):
            probs.append('host port %d is in use' % host_port(n))
    for p in probs:
        print('PROBLEM: %s' % p)
    print('dry run: %s' % ('config OK' if not probs else '%d problem(s)' % len(probs)))
    return 0 if not probs else 2


def add_args(p):
    p.add_argument('scenario', choices=sorted(SCEN))
    p.add_argument('profile', choices=('lan', 'wan'))
    p.add_argument('params', nargs='*', metavar='key=value', help='overrides of the scenario parameters')
    p.add_argument('--tag', default='a', help='the run name is <scenario>-<profile>-<tag>')
    p.add_argument('--image', default=os.environ.get('MMTORTURE_IMAGE', 'valkey-mm:lab'))
    p.add_argument('--prefix', default='mmtw', help='prefix of the container and network names')
    p.add_argument('--cli-subnet', default='10.97.1', help='first three octets of the client network /24')
    p.add_argument('--wan-subnet', default='10.97.2', help='first three octets of the WAN network /24')
    p.add_argument('--host-port', type=int, default=7890, help='node n<i> gets host port HOST_PORT+i, r1 +4')
    p.add_argument('--out', default=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'runs'))
    p.add_argument('--keep', action='store_true', help='leave the containers running at the end')
    p.add_argument('--dry-run', action='store_true', help='print the plan and check the config; start nothing')


def run(a):
    """Run one scenario. Return 0 PASS, 1 FAIL (not converged, or bad log lines), 2 config error, 3 exception."""
    C.prefix, C.cli_net, C.wan_net, C.host_port, C.image = a.prefix, a.cli_subnet, a.wan_subnet, a.host_port, a.image
    a.out = os.path.abspath(a.out)
    try:
        P = params(a.scenario, a.profile, a.params, a.tag, a.out)
    except ValueError as e:
        print('SETUP ERROR: %s' % e)
        return 2
    NETEM.update({'loss': P['loss'], 'rate': P['cap'], 'jitter': P['jitter']})
    if a.dry_run:
        return dry_run(a.scenario, a.profile, P)
    os.makedirs(P['out'], exist_ok=True)
    t_start = time.time()
    plog('%s: setup (%s)' % (P['name'], ' '.join('%s=%s' % (k, P[k]) for k in sorted(P) if k not in ('out',))))
    row = {'mode': 'wan', 'scenario': a.scenario, 'profile': a.profile, 'tag': a.tag, 'run': P['out'],
           'image': C.image, 'image_rev': containers.image_rev(C.image),
           'params': {k: v for k, v in P.items() if k != 'out'}, 'start': time.strftime('%Y-%m-%d %H:%M:%S')}
    try:
        t = time.time()
        setup(a.profile, P)
        time.sleep(3)
        converge(60)
        row['setup_s'] = round(time.time() - t, 1)
        plog('%s: load start' % P['name'])
        row = SCEN[a.scenario](P, row)
    except Exception as e:
        row['exception'] = repr(e)
        try:
            logs(P['out'])
        except Exception:
            pass
    finally:
        if row.get('exception'):
            row['verdict'] = 'ERROR'
        elif row.get('log_bad') or row.get('converge_s') is None:
            row['verdict'] = 'FAIL'
        else:
            row['verdict'] = 'PASS'
        results.write_summary(P['out'], row, report_text(row))
        results.record(a.out, 'wan', P['out'], row['verdict'], t_start,
                       {k: v for k, v in row.items() if k not in ('mode', 'run', 'verdict', 'start')})
        if not a.keep:
            teardown()
    short = {k: row.get(k) for k in ('verdict', 'ops_s', 'lat_p50', 'lat_p99', 'lat_max', 'errors', 'converge_s',
                                     'full_syncs', 'psyncs', 'flow_holds', 'wan_tx_kBps_mm_sum', 'exception')}
    plog('%s: done %s' % (P['name'], json.dumps(short)))
    return {'PASS': 0, 'FAIL': 1}.get(row['verdict'], 3)


def report_text(r):
    """The text summary of a wan run."""
    L = ['mmtorture wan %s-%s-%s  %s' % (r.get('scenario'), r.get('profile'), r.get('tag'), r.get('run')),
         'RESULT: %s' % r.get('verdict')]
    if r.get('exception'):
        L.append('exception: %s' % r['exception'])
    p = r.get('params') or {}
    L.append('writes %s/s (target %s), latency p50 %s p99 %s max %s ms, errors %s' % (
        r.get('ops_s'), p.get('rate', 0) * p.get('threads', 0) * 3, r.get('lat_p50'), r.get('lat_p99'),
        r.get('lat_max'), r.get('errors')))
    L.append('converge %s s, full syncs %s, psyncs %s, flow holds %s (%s ms), WAN %s kB/s (3 MM), %s B/write' % (
        r.get('converge_s'), r.get('full_syncs'), r.get('psyncs'), r.get('flow_holds'), r.get('flow_hold_ms'),
        r.get('wan_tx_kBps_mm_sum'), r.get('bytes_per_write')))
    for k in ('links_up_after_heal_s', 'n3_writes_during_cut', 'restart_stop_s', 'restart_ready_s', 'n2_after',
              'fullsync_s', 'window_tx_MB', 'window_rx_MB', 'dbsize'):
        if k in r:
            L.append('%s: %s' % (k, json.dumps(r[k])))
    L.append('log: %s' % ('ok' if not r.get('log_bad') else json.dumps(r['log_bad'])))
    return '\n'.join(L)
