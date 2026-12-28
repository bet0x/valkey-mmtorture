# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Helpers of the lab runs (mmtorture.py tool <name> ...).

  report RUN            the text summary of a run directory of any mode (summary.json)
  soakcheck RUN         soak: the slopes, the growth check and the idle drain check again, offline (no server)
  keydiff PORT PORT..   the keys whose DEBUG DIGEST-VALUE, type or TTL differ on local nodes, with the values
  opsof RUN KEY [SEED]  the commands of each soak loader on one key (the stream again from the seed)
  opsplit               a 3-node mesh with a part of the soak load (--only, --without); divergences, convergence
  ttlwatch              a 3-node mesh with the list load: TTLs that go away while the key stays
  edgettl BASE N [CMD]  hash writes on n2 at -4..+4 ms around the expire time of the key on n1
  opttl BASE            the TTL of a key that a write on another node makes again after an element delete emptied it
  aofgrep FILE KEY      the commands of an AOF file that contain the key
  holds RUN HH:MM:SS    wan: the seconds each node held the client writes after the heal of a cut
  wantable [TAG ..]     wan: markdown tables of the newest run of each name in --out
"""
import argparse
import glob
import json
import multiprocessing
import os
import random
import subprocess
import sys
import time

from . import soak
from .common import HOST, Conn, RErr, num

mp = multiprocessing.get_context('fork')


def report(argv):
    run = argv[0]
    s = json.load(open(os.path.join(run, 'summary.json')))
    mode = s.get('mode')
    if mode == 'soak':
        print(soak.report_text(s))
        ev = os.path.join(run, 'events.log')
        if os.path.exists(ev):
            full = [ln for ln in open(ev) if 'full sync' in ln.lower() and 'FAIL' in ln]
            print('full sync FAIL lines: %d' % len(full))
    elif mode == 'wan':
        from .wan import report_text
        print(report_text(s))
    else:
        txt = os.path.join(run, 'summary.txt')
        print(open(txt).read() if os.path.exists(txt) else json.dumps(s, indent=1)[:4000])
    return 0


def soakcheck(argv):
    """Compute the slopes, the growth check (from samples.jsonl), the idle drain check (from the idle_sample of
    summary.json, with the fields it has) and the verdict of a soak run directory again and print the text summary.
    Return 0 for PASS, else 1. Write nothing."""
    if len(argv) != 1:
        print('usage: mmtorture.py tool soakcheck RUN')
        return 2
    run = argv[0]
    s = json.load(open(os.path.join(run, 'summary.json')))
    cfg = s.get('config') or {}
    hist = []
    for ln in open(os.path.join(run, 'samples.jsonl')):
        try:
            hist.append(json.loads(ln))
        except ValueError:
            pass
    if not hist or not s.get('start'):
        print('no samples or no start time in %s' % run)
        return 2
    nodes = list(hist[0]['nodes'])
    old_verdict, old_flags, old_idle = s.get('verdict'), s.get('growth_flags'), s.get('idle_flags')
    warmup = cfg.get('warmup', 1800)
    s['slopes'] = soak.slopes(hist, s['start'], warmup, cfg.get('slope_window', 3 * 3600), nodes)
    s['growth_check'] = soak.growth_check(hist, s['start'], warmup, cfg.get('max_growth_pct_h', 0.5), nodes,
                                         cfg.get('growth_t', 3.0))
    s['growth_flags'] = s['growth_check']['flags']
    if s.get('idle_sample'):
        ic = soak.idle_check(s['idle_sample'])
        saved = s.get('idle_check') or {}
        ic.update({k: saved[k] for k in ('samples', 'residue_counts', 'idle_s') if k in saved})
        s['idle_check'], s['idle_flags'] = ic, ic['flags']
    if old_verdict in ('PASS', 'CHECK'):
        bad = s['growth_flags'] or s.get('idle_flags') or s.get('load_errors') or s.get('conn_errors')
        s['verdict'] = 'CHECK' if bad else 'PASS'
    print(soak.report_text(s))
    print('saved verdict %s, saved growth flags %s, saved idle residue %s' % (old_verdict, old_flags, old_idle))
    return 0 if s.get('verdict') == 'PASS' else 1


def scan(c):
    cur, keys = '0', []
    while True:
        cur, ks = c.cmd('SCAN', cur, 'COUNT', 1000)
        keys += ks
        if cur == '0':
            return keys


def val(c, k, t):
    if t == 'string':
        return c.cmd('GET', k)
    if t == 'hash':
        return sorted(c.cmd('HGETALL', k))
    if t == 'list':
        return c.cmd('LRANGE', k, 0, -1)
    if t == 'set':
        return sorted(c.cmd('SMEMBERS', k))
    if t == 'zset':
        return c.cmd('ZRANGE', k, 0, -1, 'WITHSCORES')
    if t == 'stream':
        return c.cmd('XRANGE', k, '-', '+')
    return t


def keydiff(argv):
    p = argparse.ArgumentParser(prog='mmtorture.py tool keydiff')
    p.add_argument('ports', type=int, nargs='+')
    p.add_argument('--host', default=HOST)
    p.add_argument('--max', type=int, default=20, help='keys to print')
    a = p.parse_args(argv)
    conns = [Conn(a.host, x, 60) for x in a.ports]
    allk = set()
    for c in conns:
        allk |= set(scan(c))
    allk = sorted(allk)
    rows = {}
    for c, port in zip(conns, a.ports):
        res, ttl, typ = [], [], []
        for i in range(0, len(allk), 2000):
            part = allk[i:i + 2000]
            res += c.pipe([('DEBUG', 'DIGEST-VALUE', k) for k in part])
            ttl += c.pipe([('PTTL', k) for k in part])
            typ += c.pipe([('TYPE', k) for k in part])
        rows[port] = {k: (str(d), t, ty) for k, d, t, ty in zip(allk, res, ttl, typ)}
    diff = [k for k in allk if len(set((rows[x][k][0], rows[x][k][2]) for x in a.ports)) > 1]
    print('keys %d, different %d' % (len(allk), len(diff)))
    for k in diff[:a.max]:
        print('== %s' % k)
        for c, port in zip(conns, a.ports):
            d, t, ty = rows[port][k]
            print('  %d type=%s pttl=%s digest=%s value=%s' % (port, ty, t, d, str(val(c, k, ty))[:300]))
            ki = c.cmd('DEBUG', 'MM-KEYINFO', k)
            if not isinstance(ki, RErr):
                print('     mm: %s' % (ki,))
    return 1 if diff else 0


def opsof(argv):
    run, key = argv[0], argv[1]
    seed = int(argv[2]) if len(argv) > 2 else 122
    s = json.load(open(os.path.join(run, 'summary.json'))) if os.path.exists(os.path.join(run, 'summary.json')) else {}
    cluster = s.get('topology') == 'cluster' or 'cluster' in os.path.basename(run.rstrip('/'))
    names = ('a1', 'a2', 'a3', 'b1', 'b2', 'b3') if cluster else ('n1', 'n2', 'n3')
    keys = soak.owned_keys('cluster' if cluster else 'mesh', names)
    shard = None
    if cluster:
        from .common import key_slot, slot_ranges
        sl = key_slot(key)
        shard = next(j for j, (lo, hi) in enumerate(slot_ranges(3)) if lo <= sl <= hi)
    for i, node in enumerate(names):
        w, n = [], 0
        for ln in open(os.path.join(run, 'load-%s.jsonl' % node)):
            r = json.loads(ln)
            w.append((n, n + r['ops'], r['t'] - 60, r['t']))
            n += r['ops']
        total = w[-1][1] if w else 0
        if cluster and int(node[1]) - 1 != shard:
            continue
        gen = soak.Gen(node, keys[node], random.Random(seed + i * 1000), cluster)
        for idx in range(total + 20000):
            c = gen.next()
            if len(c) > 1 and c[1] == key or (c[0] == 'MSET' and key in c):
                tw = next(('%s-%s' % (time.strftime('%H:%M:%S', time.localtime(a)),
                                      time.strftime('%H:%M:%S', time.localtime(b)))
                           for lo, hi, a, b in w if lo <= idx < hi), 'after')
                print('%s %8d %s %s' % (node, idx, tw, ' '.join(str(x) for x in c)))
    return 0


def mesh3(base, run, src, extra=''):
    """Start a 3-node MM mesh of soak nodes on ports base..base+2 and link it (REPLICAOF ADD)."""
    nodes = [soak.Node('n%d' % (i + 1), base + i, run, 'mm', src, extra=extra) for i in range(3)]
    for n in nodes:
        n.start()
    for x in nodes:
        for y in nodes:
            if x is not y:
                x.cmd('REPLICAOF', 'ADD', HOST, y.port)
    return nodes


def wait_synced(nodes, limit=60):
    t0 = time.time()
    while time.time() - t0 < limit and not all(n.info('multimaster').get('mm_synced') == '1' for n in nodes):
        time.sleep(0.5)


def start_loaders(nodes, run, keys, rate, only, seed0=7):
    stop, pause = mp.Event(), mp.Event()
    procs = []
    for i, n in enumerate(nodes):
        v = mp.Value('i', 0)
        p = mp.Process(target=soak.loader_main, args=(n.name, n.port, keys, rate, 10, seed0 + i, False,
                                                      os.path.join(run, 'load-%s.jsonl' % n.name), stop, pause, v,
                                                      only), daemon=True)
        p.start()
        procs.append(p)
    return stop, procs


def tool_dir(a, name):
    run = os.path.join(os.path.abspath(a.out), time.strftime('%Y%m%d-%H%M%S') + '-' + name)
    os.makedirs(run, exist_ok=True)
    return run


def common_args(p):
    which = __import__('shutil').which('valkey-server')
    p.add_argument('--src', default=os.environ.get('VALKEY_SRC') or (os.path.dirname(which) if which else None))
    p.add_argument('--out', default=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'runs'))


def opsplit(argv):
    p = argparse.ArgumentParser(prog='mmtorture.py tool opsplit')
    common_args(p)
    p.add_argument('--base-port', type=int, required=True)
    p.add_argument('--duration', type=int, default=180)
    p.add_argument('--rate', type=int, default=3000)
    p.add_argument('--only', default='')
    p.add_argument('--without', default='')
    p.add_argument('--tag', default='x')
    p.add_argument('--server-args', default='')
    p.add_argument('--keep', action='store_true')
    p.add_argument('--monitor', action='store_true')
    a = p.parse_args(argv)
    only = set(x for x in a.only.split(',') if x)
    if a.without:
        allops = set(fn.__name__ for fn in soak.Gen('x', {f: [0] for f in soak.FAMILIES}, random.Random(0),
                                                    False).table)
        only = allops - set(a.without.split(','))
    run = tool_dir(a, 'opsplit-' + a.tag)
    conv = 'no'
    nodes = []
    try:
        nodes = mesh3(a.base_port, run, a.src, a.server_args)
        wait_synced(nodes)
        keys = {f: list(range(c)) for f, c in soak.FAMILIES.items()}
        mons = []
        if a.monitor:
            for n in nodes:
                mons.append(subprocess.Popen([os.path.join(a.src, 'valkey-cli'), '-p', str(n.port), 'MONITOR'],
                                             stdout=open(os.path.join(run, 'monitor-%s.txt' % n.name), 'w')))
        stop, procs = start_loaders(nodes, run, keys, a.rate, only)
        time.sleep(a.duration)
        stop.set()
        for x in procs:
            x.join(10)
        time.sleep(5)
        for m in mons:
            m.terminate()
        div = [num(n.info('multimaster').get('mm_divergence_detected')) for n in nodes]
        conv = 'no: %s' % [(n.name, n.cmd('DEBUG', 'DIGEST'), n.info('multimaster').get('mm_digest'), n.cmd('DBSIZE'))
                           for n in nodes]
        t0 = time.time()
        while time.time() - t0 < 60:
            d = set(n.cmd('DEBUG', 'DIGEST') for n in nodes)
            m = set(n.info('multimaster').get('mm_digest') for n in nodes)
            if len(d) == 1 and len(m) == 1:
                conv = 'yes in %.1f s' % (time.time() - t0)
                break
            time.sleep(0.5)
        print('%s only=%s divergences=%s converged=%s run=%s' % (
            a.tag, a.without and ('-' + a.without) or a.only or 'all', div, conv, run), flush=True)
    finally:
        if not a.keep or conv.startswith('yes'):
            soak.stop_nodes(nodes, 5)
    return 0 if conv.startswith('yes') else 1


def ttlwatch(argv):
    p = argparse.ArgumentParser(prog='mmtorture.py tool ttlwatch')
    common_args(p)
    p.add_argument('--base-port', type=int, required=True)
    p.add_argument('--duration', type=int, default=120)
    p.add_argument('--rate', type=int, default=300)
    p.add_argument('--keys', type=int, default=1000)
    a = p.parse_args(argv)
    run = tool_dir(a, 'ttlwatch')
    nodes = mesh3(a.base_port, run, a.src)
    try:
        wait_synced(nodes)
        mons = [subprocess.Popen([os.path.join(a.src, 'valkey-cli'), '-p', str(n.port), 'MONITOR'],
                                 stdout=open(os.path.join(run, 'monitor-%s.txt' % n.name), 'w')) for n in nodes]
        keys = {f: list(range(c)) for f, c in soak.FAMILIES.items()}
        keys['l'] = list(range(a.keys))
        only = {'lpush', 'rpush', 'lpop', 'rpop', 'ltrim', 'expire_l'}
        stop, procs = start_loaders(nodes, run, keys, a.rate, only)
        names = ['soak:l:%d' % i for i in keys['l']]
        out = open(os.path.join(run, 'ttl-events.txt'), 'w')
        last = [dict() for _ in nodes]
        watch = [Conn(HOST, n.port) for n in nodes]
        end = time.time() + a.duration
        events = 0
        while time.time() < end:
            for j, c in enumerate(watch):
                now = time.time()
                r = c.pipe([('PTTL', k) for k in names])
                for k, t in zip(names, r):
                    prev = last[j].get(k)
                    if prev is not None and prev > 300 and t == -1:
                        out.write('%.6f %s %s ttl %d -> -1 (key stays)\n' % (now, nodes[j].name, k, prev))
                        events += 1
                    last[j][k] = t
            out.flush()
            time.sleep(0.1)
        stop.set()
        for x in procs:
            x.join(10)
        time.sleep(5)
        for m in mons:
            m.terminate()
        print('ttl lost events: %d, run %s' % (events, run))
    finally:
        soak.stop_nodes(nodes, 5)
    return 1 if events else 0


def edgettl(argv):
    p = argparse.ArgumentParser(prog='mmtorture.py tool edgettl')
    common_args(p)
    p.add_argument('base_port', type=int)
    p.add_argument('n', type=int)
    p.add_argument('cmd', nargs='?', default='HSET', choices=('HSET', 'HINCRBY'))
    a = p.parse_args(argv)
    run = tool_dir(a, 'edgettl')
    nodes = mesh3(a.base_port, run, a.src)
    time.sleep(3)
    n1, n2, n3 = nodes
    rng = random.Random(1)
    offs = {}
    bad = {}
    try:
        for i in range(a.n):
            k = 'edge:%d' % i
            n1.cmd('HSET', k, 'a', '1')
            w = int(time.time() * 1000) + 300
            n1.cmd('PEXPIREAT', k, w)
            off = rng.randint(-4, 4)
            offs[k] = off
            target = (w + off) / 1000.0
            while time.time() < target:
                pass
            if a.cmd == 'HSET':
                n2.cmd('HSET', k, 'f', '1')
            else:
                n2.cmd('HINCRBY', k, 'f', '1')
        time.sleep(2)
        for i in range(a.n):
            k = 'edge:%d' % i
            vals = [tuple(sorted(x.cmd('HGETALL', k) or [])) for x in nodes]
            if len(set(vals)) > 1:
                bad.setdefault(offs[k], []).append((k, vals))
        print('%s keys %d, different %d, by offset: %s' % (a.cmd, a.n, sum(len(v) for v in bad.values()),
                                                         {o: len(v) for o, v in sorted(bad.items())}))
        for o, v in sorted(bad.items()):
            print(o, v[0])
    finally:
        soak.stop_nodes(nodes, 5)
    return 1 if bad else 0


OPTTL_CASES = [
    ('zset', ['ZADD', '{k}', '1', 'a'], ['ZREM', '{k}', 'a'], ['ZINCRBY', '{k}', '8', 'b']),
    ('zset', ['ZADD', '{k}', '1', 'a'], ['ZREM', '{k}', 'a'], ['ZADD', '{k}', '8', 'b']),
    ('hash', ['HSET', '{k}', 'a', '1'], ['HDEL', '{k}', 'a'], ['HINCRBY', '{k}', 'b', '8']),
    ('hash', ['HSET', '{k}', 'a', '1'], ['HDEL', '{k}', 'a'], ['HINCRBYFLOAT', '{k}', 'b', '1.5']),
    ('hash', ['HSET', '{k}', 'a', '1'], ['HDEL', '{k}', 'a'], ['HSET', '{k}', 'b', '8']),
    ('set', ['SADD', '{k}', 'a'], ['SREM', '{k}', 'a'], ['SADD', '{k}', 'b']),
    ('list', ['RPUSH', '{k}', 'a'], ['LPOP', '{k}'], ['RPUSH', '{k}', 'b']),
]


def opttl(argv):
    p = argparse.ArgumentParser(prog='mmtorture.py tool opttl')
    common_args(p)
    p.add_argument('base_port', type=int)
    a = p.parse_args(argv)
    run = tool_dir(a, 'opttl')
    nodes = mesh3(a.base_port, run, a.src)
    time.sleep(3)
    n1, n2, n3 = nodes
    diff = 0
    try:
        for i, (typ, mk, rm, again) in enumerate(OPTTL_CASES):
            k = 'opttl:%d' % i
            f = lambda c: [x.format(k=k) for x in c]
            n1.cmd(*f(mk))
            n1.cmd('PEXPIRE', k, 100000)
            time.sleep(0.3)
            n1.cmd(*f(rm))
            time.sleep(0.3)
            n2.cmd(*f(again))
            time.sleep(0.5)
            t = [n.cmd('PEXPIRETIME', k) for n in nodes]
            diff += len(set(t)) > 1
            print('%-5s %-13s' % (typ, again[0]), ' '.join('%s=%s' % (n.name, x) for n, x in zip(nodes, t)))
    finally:
        soak.stop_nodes(nodes, 5)
    return 1 if diff else 0


def aof_cmds(data):
    i, n = 0, len(data)
    while i < n:
        if data[i:i + 1] != b'*':
            j = data.index(b'\n', i)
            i = j + 1
            continue
        j = data.index(b'\r\n', i)
        cnt = int(data[i + 1:j])
        i = j + 2
        args = []
        for _ in range(cnt):
            j = data.index(b'\r\n', i)
            ln = int(data[i + 1:j])
            i = j + 2
            args.append(data[i:i + ln])
            i += ln + 2
        yield args


def aofgrep(argv):
    path, key = argv[0], argv[1].encode()
    data = open(path, 'rb').read()
    for idx, a in enumerate(aof_cmds(data)):
        if any(key == x or key in x for x in a[1:]):
            print(idx, ' '.join(x.decode('latin1')[:80] for x in a))
    return 0


def holds(argv):
    import collections
    d, heal = argv[0], argv[1]
    rows = [json.loads(ln) for ln in open(os.path.join(d, 'samples.jsonl'))]
    day = time.strftime('%Y-%m-%d', time.localtime(rows[0]['t']))
    th = time.mktime(time.strptime(day + ' ' + heal, '%Y-%m-%d %H:%M:%S'))
    for n in ('n1', 'n2', 'n3'):
        held = [r for r in rows if r['t'] >= th and str(r.get(n, {}).get('mm_flow_holding')) == '1']
        reasons = collections.Counter(r[n].get('mm_flow_lag_reason', '') for r in held)
        last = round(held[-1]['t'] - th, 1) if held else None
        print('%s: held samples after heal %d, last at +%s s, reasons %s' % (n, len(held), last, dict(reasons)))
    for r in rows:
        if r['t'] < th - 2 or r['t'] > th + 45:
            continue
        print('+%5.1f ' % (r['t'] - th) + ' | '.join('%s h=%s r=%s lag=%s pf=%s' % (
            n, r.get(n, {}).get('mm_flow_holding'), r.get(n, {}).get('mm_flow_lag_reason', '')[:8],
            r.get(n, {}).get('mm_flow_link_lag_ms'), r.get(n, {}).get('mm_pending_frames')) for n in ('n1', 'n2', 'n3')))
    return 0


def wantable(argv):
    p = argparse.ArgumentParser(prog='mmtorture.py tool wantable')
    p.add_argument('tags', nargs='*', default=['m', 'lag2000', 'nofwd', 'relink', 'off'])
    p.add_argument('--out', default=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'runs'))
    a = p.parse_args(argv)
    R = {}
    for f in sorted(glob.glob(os.path.join(a.out, '*', 'summary.json')), key=os.path.getmtime):
        r = json.load(open(f))
        if r.get('mode') != 'wan' or r.get('tag') not in a.tags:
            continue
        R['%s-%s-%s' % (r['scenario'], r['profile'], r['tag'])] = r

    def v(x):
        return '-' if x is None else str(x)
    print('| run | verdict | target w/s | done w/s | p50 ms | p99 ms | max ms | errors | converge s | full syncs | '
          'psyncs | flow holds | hold ms | WAN kB/s (3 MM) | B/write | log |')
    print('|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|')
    for k in sorted(R):
        r = R[k]
        pr = r['params']
        bad = 'exception' if r.get('exception') else ('ok' if not r.get('log_bad') else 'see run')
        print('| %s | %s | %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |' % (
            k, r.get('verdict'), pr['rate'] * pr['threads'] * 3, v(r.get('ops_s')), v(r.get('lat_p50')),
            v(r.get('lat_p99')), v(r.get('lat_max')), v(r.get('errors')), v(r.get('converge_s')),
            v(r.get('full_syncs')), v(r.get('psyncs')), v(r.get('flow_holds')), v(r.get('flow_hold_ms')),
            v(r.get('wan_tx_kBps_mm_sum')), v(r.get('bytes_per_write')), bad))
    return 0


TOOLS = {'report': report, 'soakcheck': soakcheck, 'keydiff': keydiff, 'opsof': opsof, 'opsplit': opsplit,
         'ttlwatch': ttlwatch, 'edgettl': edgettl, 'opttl': opttl, 'aofgrep': aofgrep, 'holds': holds,
         'wantable': wantable}


def main(argv):
    if not argv or argv[0] not in TOOLS:
        print(__doc__)
        return 2
    return TOOLS[argv[0]](argv[1:])
