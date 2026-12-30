# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""The checker of the soak, jepsen, wan and remote modes.

- Digests: wait_converged() polls a probe until the nodes converge, and groups_equal() compares a value (mm_digest,
  DEBUG DIGEST) in groups of nodes that must have the same data.
- History (check_history): registers (LWW), counters, lists and the key dumps of a recorded run (jepsen mode).
- Data: dump_pipelined() reads all keys of a node. The history check of the remote mode is in remote_check.py: there,
  the clocks of the nodes are measured, and not set by the harness.
- Logs: the line patterns of a crash, a full sync and a warning (LOG_RULES) and scan_lines().
"""
import bisect
import json
import os
import re
import time

from .common import RErr

MARGIN = 0.005
SKEW_LAG = 0.15
AOF_WINDOW = 2.5

CRASH_RE = re.compile(r'BUG REPORT|crashed by signal|ASSERTION FAILED|Guru Meditation|Assertion failed|panic', re.I)
FULLSYNC_RE = re.compile(r'PRIMARY <-> REPLICA sync: Loading DB in memory|MM merge from peer .* completed|Full resync')
WAN_BAD_RE = re.compile(r'crashed|ASSERTION|Assertion|panic|divergence|WATCHDOG|Guru|corrupt', re.I)
WAN_FULL_RE = re.compile(r'Starting BGSAVE for SYNC|Full resync requested|Starting diskless')
HISTORY_LOG_RULES = (('ASSERTION FAILED', True), ('crashed by signal', True), ('BUG REPORT', True),
                     ('Guru Meditation', True), ('WATCHDOG', False), ('divergence', False))
PSYNC_OK_RE = re.compile(r'Successful partial resynchronization with primary')
PSYNC_BAD_RE = re.compile(r'Partial resynchronization not possible|Full resync from primary')


def wait_converged(probe, timeout, need=1, step=0.5):
    """Call probe() until it returns (True, detail) need times in a row, at most timeout seconds. probe() can raise
    OSError or ConnectionError (a poll that is not ok). Return a dict: ok, first (seconds from the start to the first
    ok poll of the last row of ok polls), secs (seconds from the start to the end of the wait) and detail (of the last
    poll)."""
    t0 = time.time()
    first = None
    row = 0
    detail = ''
    while True:
        try:
            ok, detail = probe()
        except (OSError, ConnectionError) as e:
            ok, detail = False, 'connection: %s' % e
        if ok:
            if first is None:
                first = time.time() - t0
            row += 1
            if row >= need:
                return {'ok': True, 'first': first, 'secs': time.time() - t0, 'detail': detail}
        else:
            first, row = None, 0
        if time.time() - t0 >= timeout:
            return {'ok': False, 'first': None, 'secs': time.time() - t0, 'detail': detail}
        time.sleep(step)


def groups_equal(values, groups, what):
    """Each group (a list of node names) must have one value in values (name -> value). Return (True, '') or (False,
    the first group that differs)."""
    for g in groups:
        vs = {n: values.get(n) for n in g}
        if len(set(vs.values())) != 1:
            return False, '%s %s' % (what, ' '.join('%s=%s' % kv for kv in vs.items()))
    return True, ''


def scan_lines(lines, rules):
    """Return {pattern: count} of the lines that contain each pattern of rules ((text, hard) pairs), and the first line
    of each hard pattern."""
    counts = {}
    firsts = []
    for ln in lines:
        for pat, hard in rules:
            if pat in ln:
                counts[pat] = counts.get(pat, 0) + 1
                if hard and counts[pat] == 1:
                    firsts.append(ln.strip()[:200])
    return counts, firsts


def dump_node(c):
    """Return all keys of a node: {key: {'t': type, 'v': value, 'ttl': PTTL or -1}}. Closes the connection."""
    keys = []
    cur = '0'
    while True:
        r = c.cmd('SCAN', cur, 'COUNT', 1000)
        cur = r[0]
        keys.extend(r[1])
        if cur == '0':
            break
    out = {}
    for k in sorted(set(keys)):
        t = c.cmd('TYPE', k)
        if t == 'string':
            v = c.cmd('GET', k)
        elif t == 'hash':
            x = c.cmd('HGETALL', k)
            v = dict(zip(x[0::2], x[1::2])) if isinstance(x, list) else x
        elif t == 'set':
            x = c.cmd('SMEMBERS', k)
            v = sorted(x) if isinstance(x, list) else x
        elif t == 'list':
            v = c.cmd('LRANGE', k, 0, -1)
        elif t == 'none':
            continue
        else:
            v = '<%s>' % t
        ttl = c.cmd('PTTL', k)
        out[k] = {'t': t, 'v': v, 'ttl': ttl if isinstance(ttl, int) and ttl >= 0 else -1}
    c.close()
    return out


def scan_keys(c, match=None):
    """Return the set of the keys of the selected database."""
    keys = set()
    cur = '0'
    while True:
        r = c.cmd('SCAN', cur, *(('MATCH', match) if match else ()) + ('COUNT', 5000))
        if not isinstance(r, list):
            raise ConnectionError('SCAN: %s' % r)
        cur = r[0]
        keys.update(r[1])
        if cur == '0':
            return keys


READERS = {'string': lambda k: ('GET', k), 'hash': lambda k: ('HGETALL', k), 'set': lambda k: ('SMEMBERS', k),
           'list': lambda k: ('LRANGE', k, 0, -1), 'zset': lambda k: ('ZRANGE', k, 0, -1, 'WITHSCORES'),
           'stream': lambda k: ('XRANGE', k, '-', '+')}


def dump_pipelined(c, match=None, batch=200):
    """Return all keys of a node as {key: (type, value, expire time in unix ms or -1)}. It uses pipelines, so a long
    round trip costs little. A hash is a dict and a set is a sorted list. The value of an other type is its DUMP."""
    out = {}
    keys = sorted(scan_keys(c, match))
    for i in range(0, len(keys), batch):
        part = keys[i:i + batch]
        r = c.pipe([x for k in part for x in (('TYPE', k), ('PEXPIRETIME', k))])
        rows = [(k, r[2 * j], r[2 * j + 1]) for j, k in enumerate(part) if r[2 * j] != 'none']
        vals = c.pipe([READERS.get(t, lambda k: ('DUMP', k))(k) for k, t, _ in rows])
        for (k, t, x), v in zip(rows, vals):
            if isinstance(v, RErr) or not isinstance(x, int):
                raise ConnectionError('read of %s: %s %s' % (k, v, x))
            if v is None or x == -2:
                continue
            if t == 'hash':
                v = dict(zip(v[0::2], v[1::2]))
            elif t == 'set':
                v = sorted(v)
            out[k] = (t, v, x)
    return out


class Bounds:
    """Clock bounds of a write from the skew history of the nodes. A new skew is in use at most SKEW_LAG seconds
    after the harness wrote it (the shim reads its file again each 50 ms)."""

    def __init__(self, skew_log, n):
        self.logs = [[(t, s / 1e6) for t, s in lg] for lg in skew_log]
        self.times = [[t for t, _ in lg] for lg in self.logs]
        self.n = n
        ends = []
        for lg in self.logs:
            for j in range(len(lg) - 1):
                te = lg[j + 1][0] + SKEW_LAG
                ends.append((te, te + lg[j][1]))
        ends.sort()
        self.end_ts = [e[0] for e in ends]
        self.prefix = []
        m = float('-inf')
        for _, v in ends:
            m = max(m, v)
            self.prefix.append(m)

    def active(self, i, t):
        """The skews of node i that can be in use at time t."""
        lg = self.logs[i]
        k = max(bisect.bisect_right(self.times[i], t) - 1, 0)
        out = [lg[k][1]]
        if k > 0 and t - lg[k][0] < SKEW_LAG:
            out.append(lg[k - 1][1])
        return out

    def low(self, i, t):
        """The lowest clock (seconds) that a write on node i invoked at time t can have."""
        return t + min(self.active(i, t))

    def up(self, t):
        """The highest clock (seconds) that any write completed at time t can have: the highest wall clock with skew
        of all nodes up to t (the HLC takes the highest clock that it saw)."""
        best = max(t + max(self.active(i, t)) for i in range(self.n))
        k = bisect.bisect_right(self.end_ts, t)
        if k > 0:
            best = max(best, self.prefix[k - 1])
        return best


def summarize_faults(events):
    out = {}
    for e in events:
        k = 'partition-' + e['pkind'] if e['kind'] == 'partition' else e['kind']
        out[k] = out.get(k, 0) + 1
    return out


def opstr(o):
    return '%s %s %s %s on node#%d/e%d [%.3f..%.3f] %s cls=%s lo=%.6f up=%.6f' % (
        o['w'], o['f'], o['k'], o['a'], o['n'], o['e'], o['ti'], o['tc'], o['o'], o.get('cls'), o['lo'], o['up'])


def classify_writes(hist, ev, names, B):
    """Classify the writes of a history: 'd' durable (acknowledged, and its node process was not lost before the write
    reached a peer: a sentinel written after it was seen on a peer, AOF and 2.5 s, or SIGTERM with AOF), 'm' maybe
    (acknowledged but not durable, or unknown result). Deletes that removed nothing are no-ops (not propagated, upstream
    dirty rule). Return (writes, stats)."""
    aof = ev['aof']
    kills = {}
    for e in ev['events']:
        if e['kind'] in ('kill', 'term'):
            kills[(e['node'], e['epoch'])] = e
    sent = {}
    for nm, d in ev['sentinels'].items():
        i = names.index(nm)
        conf = {int(k): v for k, v in d['conf'].items()}
        sent[i] = sorted((t0, conf.get(s, float('inf'))) for (s, t0, ep) in d['sent'])

    def durable(o):
        e = kills.get((o['n'], o['e']))
        if e is None:
            return True
        tk = e['t']
        if e['kind'] == 'term' and aof[o['n']] == 'yes':
            return True
        if aof[o['n']] == 'yes' and tk - o['tc'] > AOF_WINDOW:
            return True
        for (t0, tconf) in sent.get(o['n'], []):
            if t0 > o['tc'] and tconf < tk:
                return True
        return False

    writes = []
    stats = {'ops': len(hist), 'ok': 0, 'fail': 0, 'info': 0, 'reads': 0, 'maybe_acked': 0}
    noop = 0
    for o in hist:
        stats[o['o']] += 1
        if o['f'] == 'get':
            stats['reads'] += 1
            continue
        if o['o'] == 'fail':
            continue
        if o['o'] == 'ok' and o['f'] in ('del', 'sdel', 'hkdel', 'ldel', 'srem', 'hdel') and o.get('r') == 0:
            noop += 1
            continue
        if o['o'] == 'ok':
            o['cls'] = 'd' if durable(o) else 'm'
            if o['cls'] == 'm':
                stats['maybe_acked'] += 1
            o['up'] = B.up(o['tc']) + MARGIN
        else:
            o['cls'] = 'm'
            o['up'] = float('inf')
        o['lo'] = B.low(o['n'], o['ti']) - MARGIN
        writes.append(o)
    stats['noop_deletes'] = noop
    return writes, stats


def check_registers(writes, final, prob):
    """Registers (string values, hash fields, set members, list elements): LWW. The final state of each register must
    come from a write that no acknowledged durable write certainly follows. The order is certain when the clock bounds
    do not overlap, or when both writes went to the same node process one after the other. Deletes and expires are
    writes of 'absent'; an expire is a delete at the clock of the TTL (a possible delete). Also: elements that no write
    made, and keys with a TTL after the TTL wait. Return the counts."""
    regs = {}
    expiring = {}

    def addw(rk, o, val):
        regs.setdefault(rk, []).append((o, val))

    for o in writes:
        f, k, a = o['f'], o['k'], o['a']
        if f in ('set', 'swset'):
            addw((k, ''), o, a)
        elif f == 'setpx':
            addw((k, ''), o, a)
            px = o['px'] / 1000.0
            expiring[id(o)] = {'w': o['w'], 'f': 'expire', 'k': k, 'a': o['a'], 'n': o['n'], 'e': o['e'],
                               'ti': o['ti'] + px, 'tc': o['tc'] + px, 'o': 'x', 'cls': 'm',
                               'lo': o['lo'] + px, 'up': o['up'] + px + 0.001}
        elif f == 'del':
            addw((k, ''), o, None)
        elif f == 'sadd':
            addw((k, a), o, 1)
        elif f == 'srem':
            addw((k, a), o, None)
        elif f == 'hset':
            addw((k, a[0]), o, a[1])
        elif f == 'hdel':
            addw((k, a[0]), o, None)
        elif f == 'rpush':
            addw((k, a), o, 1)
    key_dels = {}
    for o in writes:
        if o['f'] in ('sdel', 'hkdel', 'ldel'):
            key_dels.setdefault(o['k'], []).append(o)

    def final_of(rk):
        k, el = rk
        ent = final.get(k)
        if ent is None:
            return None
        t, v = ent['t'], ent['v']
        if el == '':
            return v if t == 'string' else ('<type %s>' % t)
        if t == 'set':
            return 1 if el in v else None
        if t == 'hash':
            return v.get(el)
        if t == 'list':
            return 1 if el in v else None
        return '<type %s>' % t

    def tops(durables):
        top = max(durables, key=lambda x: x['lo']) if durables else None
        last_on = {}
        for d in durables:
            pk = (d['n'], d['e'])
            if pk not in last_on or d['ti'] > last_on[pk]['ti']:
                last_on[pk] = d
        return top, last_on

    kd = {}
    for k, dels in key_dels.items():
        dd = [o for o in dels if o['cls'] == 'd']
        kd[k] = (dels, dd) + tops(dd)

    def follows(c, top, last_on):
        if top is not None and top is not c and c['up'] < top['lo']:
            return top
        d = last_on.get((c['n'], c['e']))
        if c['o'] == 'ok' and d is not None and d is not c and c['tc'] < d['ti']:
            return d
        return None

    counts = {'registers': 0, 'lost': 0, 'stale': 0, 'garbage': 0, 'checked_writes': 0}
    for rk, ws in regs.items():
        counts['registers'] += 1
        fv = final_of(rk)
        own_d = [o for o, v in ws if o['cls'] == 'd']
        kdels, kdd, ktop, klast = kd.get(rk[0], ([], [], None, {}))
        counts['checked_writes'] += len(own_d)
        if fv is None:
            cands = [o for o, v in ws if v is None] + [expiring[id(o)] for o, v in ws if id(o) in expiring] + kdels
            if not own_d:
                continue
        else:
            cands = [o for o, v in ws if v == fv and id(o) not in expiring]
            if not cands:
                counts['garbage'] += 1
                prob('garbage', '%s %s' % rk, 'final value %r was not written (or only with a TTL)' % (fv,))
                continue
        otop, olast = tops(own_d)
        good = False
        witness = None
        for c in cands:
            f = follows(c, otop, olast) or follows(c, ktop, klast)
            if f is None:
                good = True
                break
            witness = (c, f)
        if good:
            continue
        kind = 'lost' if fv is None else 'stale'
        counts[kind] += 1
        if witness:
            prob(kind, '%s %s' % rk, 'final %r from %s; a durable write follows it for certain: %s' % (
                fv, opstr(witness[0]), opstr(witness[1])))
        else:
            prob(kind, '%s %s' % rk, 'final absent, but no delete or expire can explain it; durable write %s' %
                 opstr(otop))
    written = {}
    for o in writes:
        if o['f'] in ('sadd', 'rpush'):
            written.setdefault(o['k'], set()).add(o['a'])
        elif o['f'] == 'hset':
            written.setdefault(o['k'], set()).add(o['a'][0])
    for k, ent in final.items():
        if k[:2] in ('s:', 'l:', 'h:'):
            els = ent['v'] if ent['t'] in ('set', 'list') else list(ent['v'].keys()) if ent['t'] == 'hash' else []
            extra = [x for x in els if x not in written.get(k, ())]
            if extra:
                prob('garbage', k, 'elements that no write made: %s' % extra[:5])
        if ent.get('ttl', -1) >= 0:
            prob('ttl', k, 'key still has a TTL of %d ms after the TTL wait' % ent['ttl'])
    return counts


def check_lists(writes, final, names, prob):
    """Lists: no duplicates, and the order of the pushes of one worker on one node process."""
    pushes = {}
    for o in writes:
        if o['f'] == 'rpush':
            pushes.setdefault(o['k'], []).append(o)
    for k, ent in final.items():
        if not k.startswith('l:') or ent['t'] != 'list':
            continue
        v = ent['v']
        if len(v) != len(set(v)):
            dup = sorted(set(x for x in v if v.count(x) > 1))
            prob('list-dup', k, 'duplicate elements %s' % dup[:5])
        pos = {x: j for j, x in enumerate(v)}
        seqs = {}
        for o in pushes.get(k, []):
            if o['o'] == 'ok' and o['a'] in pos:
                seqs.setdefault((o['w'], o['n'], o['e']), []).append(o)
        for sk, ops in seqs.items():
            ops.sort(key=lambda x: x['ti'])
            for x, y in zip(ops, ops[1:]):
                if x['tc'] < y['ti'] and pos[x['a']] > pos[y['a']]:
                    prob('list-order', k, '%s pushed %s before %s on %s epoch %d, the list has them the other way' % (
                        sk[0], x['a'], y['a'], names[sk[1]], sk[2]))
                    break


def check_counters(writes, dumps, dn, final, prob):
    """Counters (INCRBY): on each node, the sum of the durable increments <= value <= the sum of all increments that
    can have applied. Return the number of counters."""
    ctr = {}
    for o in writes:
        if o['f'] == 'incr':
            c = ctr.setdefault(o['k'], [0, 0])
            if o['cls'] == 'd':
                c[0] += o['a']
            c[1] += o['a']
    for k, (lo, hi) in sorted(ctr.items()):
        for nm in (dn or [None]):
            ent = (dumps[nm] if nm else final).get(k)
            got = int(ent['v']) if ent and ent['t'] == 'string' else 0
            if not (lo <= got <= hi):
                prob('counter', k, 'value %d on %s not in [%d, %d] (durable sum, all possible)' % (got, nm, lo, hi))
    return len(ctr)


def check_dumps(dumps, dnames, conv, prob):
    """Digests and dumps: all sides have the same key dump, the run converged, and the DEBUG DIGEST stayed equal after
    the TTL wait. Return (the names with a dump, the final state)."""
    dn = [nm for nm in dnames if '__error__' not in dumps.get(nm, {'__error__': 1})]
    base = dumps[dn[0]] if dn else {}
    for nm in dn[1:]:
        if dumps[nm] != base:
            diff = sorted(k for k in set(dumps[nm]) | set(base) if dumps[nm].get(k) != base.get(k))
            prob('diverged', None, 'dump of %s differs from %s in %d keys, first %s' % (nm, dn[0], len(diff), diff[:10]))
    for nm in dnames:
        if nm not in dn:
            prob('no-dump', nm, str(dumps.get(nm)))
    if not conv.get('converged'):
        prob('not-converged', None, 'digests %s' % conv.get('digests'))
    elif not conv.get('after_ttl_equal', True):
        prob('diverged', None, 'DEBUG DIGEST differs after the TTL wait: %s' % conv.get('after_ttl'))
    return dn, base


def check_history(run, out_dir=None):
    """Check the history of a jepsen run against its final state: dumps and digests, registers, lists, counters and the
    node logs. Write summary.json and summary.txt; return 0 (PASS) or 1 (FAIL)."""
    from . import results
    cfg = json.load(open(os.path.join(run, 'config.json')))
    ev = json.load(open(os.path.join(run, 'events.json')))
    conv = json.load(open(os.path.join(run, 'converge.json')))
    dumps = json.load(open(os.path.join(run, 'dumps.json')))
    hist = [json.loads(ln) for ln in open(os.path.join(run, 'history.jsonl'))]
    names = cfg['names']
    n = len(names)
    B = Bounds(ev['skew_log'], n)
    writes, stats = classify_writes(hist, ev, names, B)
    problems = []

    def prob(kind, key, msg):
        problems.append({'kind': kind, 'key': key, 'msg': msg})

    dnames = cfg.get('dump_names', names)
    dn, final = check_dumps(dumps, dnames, conv, prob)
    counts = check_registers(writes, final, prob)
    check_lists(writes, final, names, prob)
    n_ctr = check_counters(writes, dumps, dn, final, prob)
    log_counts = {}
    for nm in names:
        lp = os.path.join(run, 'nodes', nm, 'valkey.log')
        if not os.path.exists(lp):
            continue
        cnt, firsts = scan_lines(open(lp, errors='replace'), HISTORY_LOG_RULES)
        for pat, c in cnt.items():
            log_counts['%s %s' % (nm, pat)] = c
        for ln in firsts:
            prob('crash', nm, ln)
    res = {'mode': 'jepsen', 'run': run, 'verdict': 'PASS' if not problems else 'FAIL', 'pass': not problems,
           'start': cfg.get('start'), 'config': cfg, 'log_counts': log_counts, 'problems': problems[:500],
           'n_problems': len(problems), 'stats': stats, 'counts': counts, 'counters': n_ctr, 'keys': len(final),
           'converge': {k: conv.get(k) for k in ('converged', 'seconds', 'after_ttl_equal')},
           'statuses': conv.get('statuses'), 'faults': summarize_faults(ev['events'])}
    lines = ['mmtorture jepsen check of %s' % run, 'result: %s' % res['verdict'],
             'ops %(ops)d: ok %(ok)d, fail %(fail)d, unknown %(info)d, reads %(reads)d, acked but not durable '
             '%(maybe_acked)d' % stats,
             'registers %(registers)d, durable writes checked %(checked_writes)d, lost %(lost)d, stale %(stale)d, '
             'garbage %(garbage)d' % counts,
             'counters %d, keys in the final state %d' % (n_ctr, len(final)),
             'converge %s' % json.dumps(res['converge']),
             'mm_status samples %s' % json.dumps(res['statuses']),
             'node log lines %s' % json.dumps(log_counts),
             'faults %s' % json.dumps(res['faults'])]
    for p in problems[:50]:
        lines.append('PROBLEM %s %s: %s' % (p['kind'], p['key'], p['msg']))
    results.write_summary(run, res, '\n'.join(lines))
    print('\n'.join(lines))
    if out_dir:
        results.record(out_dir, 'jepsen', run, res['verdict'], cfg.get('start') or time.time(), {
            'seed': cfg.get('seed'), 'nodes': len(names), 'clusters': cfg.get('clusters'), 'aof': cfg.get('aof'),
            'ops': stats['ops'], 'unknown': stats['info'], 'registers': counts['registers'],
            'checked_writes': counts['checked_writes'], 'lost': counts['lost'], 'stale': counts['stale'],
            'garbage': counts['garbage'], 'n_problems': len(problems), 'converge_s': res['converge'].get('seconds'),
            'faults': res['faults']})
    return 0 if not problems else 1
