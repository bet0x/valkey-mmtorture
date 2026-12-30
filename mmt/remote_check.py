# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""The check of the remote mode: the data of all nodes and replicas, against the histories of all load hosts.

Which of two writes is newer. The check uses these rules, in this order. It says "newer" only if a rule proves it:
1. Two writes of one site: one node made both. The later one is newer if it started after the OK of the other one.
2. The clock that the node gave to the write. The load reads it directly after the write (MULTIMASTER KEYINFO), and the
   check reads the clock of the final value. The nodes compare the same clocks, so the clocks of the load hosts do not
   matter. A clock that is not in the range of rule 3 proves nothing: the write then has a range that includes both.
3. A range for the clock. The load host measures the clock of each node against its own clock each second: the error is
   at most the round trip. A write has a clock from (its start, on the clock of its node) to (its end, on the most
   advanced clock of all nodes).
If the ranges overlap, the case is doubtful. The check reports it apart and the verdict is not PASS.
"""
import bisect
import collections
import json
import os
import re
import time
import zlib

from . import results
from .check import dump_pipelined, groups_equal, wait_converged
from .common import AuthError, RErr, num, progress
from .remote import SetupError, label, member_info, replica_behind
from .remote_load import FORMAT, divergences, pad, unpad

INF = float('inf')
CLOCK_MARGIN = 2000
DRIFT = 0.0002
NO_CLOCK = 1000000
PART_BYTES = 150 << 20
SHOW = 50

Op = collections.namedtuple('Op', 'site w ti tc op key el val px res r clk')


def add_args(p):
    p.add_argument('--history', nargs='+', required=True, help='the history file of each site that had a load')
    p.add_argument('--timeout', type=float, default=600.0, help='seconds to wait for the convergence')
    p.add_argument('--out', default='runs', help='output directory')


class Site:
    """One history file: its head, its clock samples, its events and its last line."""

    def __init__(self, path):
        self.path = path
        self.end = None
        self.torn = 0
        self.lines = 0
        self.clocks = {}
        self.events = []
        self.misses = []
        try:
            with open(path, encoding='utf-8') as f:
                first = f.readline()
                if not first.startswith('H\t'):
                    raise SetupError('%s is not a history file' % path)
                self.head = json.loads(first[2:])
                for ln in f:
                    if not ln.endswith('\n'):
                        self.torn += 1
                    elif ln[0] == 'O':
                        self.lines += 1
                    elif ln[0] == 'C':
                        _, s, t, lo, hi = ln.split('\t')
                        self.clocks.setdefault(s, []).append((int(t), int(lo), int(hi)))
                    elif ln[0] == 'V':
                        _, t, x = ln.split('\t', 2)
                        self.events.append((int(t), json.loads(x)))
                    elif ln[0] == 'M':
                        self.misses.append(ln.rstrip('\n').split('\t')[1:])
                    elif ln[0] == 'E':
                        self.end = json.loads(ln[2:])
        except (OSError, ValueError, UnicodeDecodeError) as e:
            raise SetupError('history %s: %s' % (path, e))
        if self.head.get('format') != FORMAT:
            raise SetupError('history %s: format %s, this version reads %s' % (path, self.head.get('format'), FORMAT))
        self.name = self.head['site']
        self.t0 = self.head['t0']
        for v in self.clocks.values():
            v.sort()
        self.times = {s: [x[0] for x in v] for s, v in self.clocks.items()}
        self.unmeasured = [s for s in self.head['sites'] if s not in self.clocks]
        self.restarts = [t for t, e in self.events if e['kind'] == 'restart' and e['site'] == self.name]

    def complete(self):
        return self.end is not None and not self.torn and self.end.get('O') == self.lines

    def offset(self, s, t):
        """Return the range (lo, hi) of the clock of node s minus the clock of this load host at the time t: the widest
        range of the samples before and after t, plus a margin for the drift since these samples."""
        v = self.clocks.get(s)
        if not v:
            v = self.clocks.get(self.name)
            if not v:
                return -NO_CLOCK, NO_CLOCK
            extra = NO_CLOCK
            s = self.name
        else:
            extra = 0
        k = bisect.bisect_left(self.times[s], t)
        near = v[max(0, k - 1):k + 1]
        m = extra + CLOCK_MARGIN + DRIFT * min(abs(x[0] - t) for x in near)
        return min(x[1] for x in near) - m, max(x[2] for x in near) + m

    def range(self, ti, tc):
        """Return the lowest and the highest clock (unix microseconds) of a write from ti to tc."""
        lo = self.t0 + ti + self.offset(self.name, ti)[0]
        hi = self.t0 + tc + max(self.offset(s, tc)[1] for s in self.head['sites'])
        return lo, hi


def read_ops(site, part, parts):
    """Return the writes of a history whose key is in one part (of parts) of all keys."""
    out = []
    names = {}
    with open(site.path, encoding='utf-8') as f:
        for ln in f:
            if ln[0] != 'O' or not ln.endswith('\n'):
                continue
            x = ln[:-1].split('\t')
            if len(x) != 12:
                raise SetupError('history %s: bad line %r' % (site.path, ln[:100]))
            if parts > 1 and zlib.crc32(x[5].encode()) % parts != part:
                continue
            ti = int(x[2])
            key = names.setdefault(x[5], x[5])
            out.append(Op(site.name, int(x[1]), ti, ti + int(x[3]), x[4], key, x[6], x[7], int(x[8]) if x[8] else None,
                          x[9], int(x[10]) if x[10] else None, int(x[11]) if x[11] else None))
    return out


class Checker:
    """Compares the histories with the dumps. dumps is {member: {key without the prefix: (type, value, expire)}}, final
    is {(key, element): clock of the final write} and now the clock of the nodes at the dump (unix ms)."""

    def __init__(self, sites, dumps, final, now, value_size):
        self.sites = {s.name: s for s in sites}
        self.dumps = dumps
        self.final = final
        self.now = now
        self.size = value_size
        self.complete = all(s.complete() for s in sites)
        self.problems = []
        self.doubts = []
        self.n = collections.Counter()
        self.memo = {}
        self.bad_clocks = 0

    def problem(self, kind, key, el, who, msg):
        self.problems.append({'kind': kind, 'key': key, 'element': el, 'on': who, 'msg': msg})

    def doubt(self, kind, key, el, who, msg):
        self.doubts.append({'kind': kind, 'key': key, 'element': el, 'on': who, 'msg': msg})

    def bounds(self, o):
        """Return the range of the clock of a write. A write without a known result can run later: it has no end. If the
        exact clock is not in the measured range, one of the two is wrong: the range then includes both."""
        kept = self.memo.get(id(o))
        b = kept[0] if kept else None
        if b is None:
            lo, hi = self.sites[o.site].range(o.ti, o.tc)
            if o.clk is not None:
                if lo <= o.clk <= hi:
                    lo = hi = o.clk
                else:
                    self.bad_clocks += 1
                    lo, hi = min(lo, o.clk), max(hi, o.clk)
            b = (lo, hi if o.res == 'o' else INF)
            self.memo[id(o)] = (b, o)
        return b

    def newer(self, a, b, fixed=None):
        """Return 1 if write b is certainly newer than a, -1 if it is certainly older, 0 if it is not known. fixed is
        the exact clock of b, if the final state gives it. An expire is a delete at the time of the TTL: a write from
        before the TTL write is older than it, but a write from after the TTL write can be older too."""
        if a.site == b.site:
            if a.res == 'o' and a.tc < b.ti:
                return 1
            if b.op != 'expire' and b.res == 'o' and b.tc < a.ti:
                return -1
        alo, ahi = self.bounds(a)
        blo, bhi = (fixed, fixed) if fixed else self.bounds(b)
        return 1 if ahi < blo else -1 if alo > bhi else 0

    def text(self, o):
        s = self.sites[o.site]
        out = '%s %s %s%s by %s worker %d at %s (%.3f ms), result %s%s' % (
            o.op, o.key, o.el, ' ' + o.val if o.val else '', o.site, o.w,
            time.strftime('%H:%M:%S', time.localtime((s.t0 + o.ti) / 1e6)) + '.%06d' % ((s.t0 + o.ti) % 1000000),
            (o.tc - o.ti) / 1000.0, {'o': 'OK', 'u': 'not known', 'e': 'refused'}[o.res],
            ', clock %d' % o.clk if o.clk else '')
        for t in s.restarts:
            if 0 <= t - o.tc < 60000000:
                out += '; the restart of the node was seen %.1f s after it' % ((t - o.tc) / 1e6)
                break
        return out

    def judge(self, w, cands, why, what, who, others):
        """Give the reason why the effect of the acknowledged write w is not in the final state. cands are the writes
        that can be the reason, each with a clock or None. Count w as explained, doubtful or lost. others are all writes
        of the element: if a newer one with OK is also not there, only the newest one is the loss."""
        doubtful = None
        for c, clock in cands:
            r = self.newer(w, c, clock)
            if r == 1 and (c.res == 'o' or (clock and c.op != 'expire')):
                self.n['explained: ' + why(c)] += 1
                return
            if r >= 0 and doubtful is None:
                doubtful = c
        if any(o.res == 'o' and o is not w and self.newer(w, o) == 1 for o in others):
            self.n['replaced by a newer write that is itself lost or doubtful'] += 1
            return
        if doubtful is not None:
            self.n['doubtful'] += 1
            self.doubt('order', w.key, w.el, who, '%s: %s. It is not certain that this write is newer: %s' % (
                what, self.text(w), self.text(doubtful)))
            return
        self.n['lost'] += 1
        msg = '%s: %s. ' % (what, self.text(w))
        if cands:
            msg += 'This older write is in its place: %s' % self.text(cands[0][0])
        else:
            msg += 'No other write explains it'
        self.problem('lost', w.key, w.el, who, msg)

    def groups(self, key):
        """Return the different final states of a key: [(names of the nodes, state or None)]."""
        out = []
        for m, d in self.dumps.items():
            v = d.get(key)
            for g in out:
                if g[1] == v:
                    g[0].append(label(m))
                    break
            else:
                out.append(([label(m)], v))
        return out

    def garbage(self, key, el, who, msg):
        (self.problem if self.complete else self.doubt)('garbage', key, el, who, msg)

    def key(self, key, ops):
        """Check all writes of one key."""
        cls = key.split(':', 1)[0]
        for o in ops:
            self.n['writes ' + {'o': 'with OK', 'e': 'refused', 'u': 'with unknown result'}[o.res]] += 1
        live = [o for o in ops if o.res != 'e' and not (o.res == 'o' and o.r == 0 and
                                                        o.op in ('del', 'hdel', 'sadd', 'srem', 'pxat'))]
        self.n['no effect (nothing to delete, or already a member)'] += \
            sum(1 for o in ops if o.res == 'o') - sum(1 for o in live if o.res == 'o')
        groups = self.groups(key)
        for i, (who, st) in enumerate(groups):
            keep = self.n
            if i:
                self.n = collections.Counter()
            if cls in ('n', 'nh'):
                self.counter(key, live, who, st)
            else:
                self.registers(cls, key, live, who, st)
            if i:
                keep['lost'] += self.n['lost']
                keep['doubtful'] += self.n['doubtful']
                self.n = keep

    def counter(self, key, live, who, st):
        """The value must be the sum of all increments with OK, plus any part of the increments of unknown result."""
        rows = {}
        for o in live:
            r = rows.setdefault(o.el, [0, 0, 0, 0])
            v = int(o.val)
            if o.res == 'o':
                r[0] += v
                r[3] += 1
            else:
                r[1] += min(0, v)
                r[2] += max(0, v)
        want = 'string' if key.startswith('n:') else 'hash'
        if st is not None and st[0] != want:
            self.problem('type', key, '', who, 'type %s' % st[0])
            return
        have = {} if st is None else {'': st[1]} if want == 'string' else st[1]
        for el in set(rows) | set(have):
            ok, lo, hi, n = rows.get(el, (0, 0, 0, 0))
            self.n['counters'] += 1
            self.n['increments'] += n
            if lo or hi:
                self.n['counters with a range (unknown increments)'] += 1
            v = int(have.get(el, 0))
            if not ok + lo <= v <= ok + hi:
                self.n['wrong counters'] += 1
                self.problem('counter', key, el, who, 'value %d, but the %d increments with OK make %d%s' % (
                    v, n, ok, ' (from %d to %d with the unknown ones)' % (ok + lo, ok + hi) if lo or hi else ''))
            elif n and (el not in have):
                self.problem('counter', key, el, who, 'absent, but %d increments got OK' % n)
        if st is not None and st[2] != -1:
            self.problem('ttl', key, '', who, 'a counter has an expire time')

    def registers(self, cls, key, live, who, st):
        """Strings, hash fields, set members and list elements. For each element: find the write that made the final
        state, then judge each acknowledged write whose effect is not there."""
        want = {'h': 'hash', 'oh': 'hash', 'ph': 'hash', 'eh': 'hash', 's': 'set', 'os': 'set', 'l': 'list',
                'ol': 'list'}.get(cls, 'string')
        if st is not None and st[0] != want:
            self.problem('type', key, '', who, 'type %s' % st[0])
            return
        gone = []
        els = {}
        for o in live:
            if o.op == 'del':
                gone.append((o, None))
            elif o.op == 'pxat':
                if o.px < self.now:
                    gone.append((o._replace(op='expire'), o.px * 1000))
            else:
                els.setdefault(o.el, []).append(o)
        self.n['expire time writes (see the expire times)'] += sum(1 for o in live if o.op == 'pxat' and o.res == 'o')
        gone.reverse()
        if st is None:
            have = {}
        elif want == 'string':
            have = {'': unpad(st[1])}
            if pad(have[''], self.size) != st[1]:
                self.problem('garbage', key, '', who, 'the value is damaged: %r' % st[1][:80])
        elif want == 'hash':
            have = st[1]
        else:
            have = dict.fromkeys(st[1], True)
            if len(have) != len(st[1]):
                c = collections.Counter(st[1])
                self.problem('duplicate', key, '', who, 'elements that are there more than once: %s' % [
                    k for k, v in c.items() if v > 1][:5])
        for el in set(have) | set(els):
            self.element(key, el, els.get(el, []), gone, who, have.get(el), want)
        if want == 'list' and st is not None:
            self.order(key, els, st[1], who)
        if st is not None:
            self.ttl(cls, key, live, st, who)

    def element(self, key, el, ops, gone, who, v, want):
        why = {'set': 'a newer write', 'hset': 'a newer write', 'sadd': 'a newer add', 'push': 'a newer add',
               'del': 'a newer delete', 'hdel': 'a newer delete', 'srem': 'a newer delete', 'expire': 'the TTL ended'}
        adds = [o for o in ops if o.op in ('set', 'hset', 'sadd', 'push')]
        rems = [(o, None) for o in ops if o.op in ('hdel', 'srem')]
        every = ops + [o for o, _ in gone if o.op == 'del']
        if v is None:
            exp = [(o._replace(op='expire'), o.px * 1000) for o in adds if o.px and o.px < self.now]
            cands = rems[::-1] + gone + exp
            for w in adds:
                if w.res != 'o':
                    self.n['unknown writes that are not there'] += 1
                elif w.px and w.px < self.now:
                    self.n['explained: the TTL ended'] += 1
                else:
                    self.judge(w, cands, lambda c: why[c.op], 'missing', who, every)
            self.n['in the final state'] += sum(1 for o, _ in rems + (gone if want == 'string' else [])
                                                if o.res == 'o' and o.op != 'expire')
            return
        if want in ('string', 'hash'):
            made = [o for o in adds if o.val == v]
            clock = self.final.get((key, el))
        else:
            made = adds[::-1]
            clock = None
        if not made:
            self.garbage(key, el, who, 'no write of the histories made this value: %r' % (v,))
            return
        for o in made:
            if want in ('string', 'hash'):
                lo, hi = self.sites[o.site].range(o.ti, o.tc)
                if clock is not None and not lo <= clock <= (hi if o.res == 'o' else INF):
                    if o.clk is None:
                        self.bad_clocks += 1
                    a, b = self.bounds(o)
                    self.memo[id(o)] = ((min(a, clock), max(b, clock)), o)
                    clock = None
                if o.px and o.px < self.now - 5000:
                    self.problem('ttl', key, el, who, 'still there after its expire time: %s' % self.text(o))
            self.n['in the final state' if o.res == 'o' else 'unknown writes that are there'] += 1
        cands = [(o, clock) for o in made]
        for w in adds:
            if w.res == 'o' and w not in made:
                self.judge(w, cands, lambda c: why[c.op], 'missing', who, every)
            elif w.res != 'o' and w not in made:
                self.n['unknown writes that are not there'] += 1
        for w, _ in rems:
            if w.res == 'o':
                self.judge(w, cands, lambda c: why.get(c.op, 'a newer add'), 'delete without effect', who, every)
        for w, _ in gone:
            if w.res == 'o' and w.op == 'del':
                self.judge(w, cands, lambda c: why.get(c.op, 'a newer add'), 'delete without effect', who, every)

    def order(self, key, els, val, who):
        """The elements of one worker must be in the order of its pushes."""
        last = {}
        for x in val:
            for o in els.get(x, [])[:1]:
                p = last.get((o.site, o.w))
                if p is not None and p.res == o.res == 'o' and o.tc < p.ti:
                    self.problem('order', key, x, who, 'the list has them in the wrong order: %s, %s' % (
                        self.text(p), self.text(o)))
                    return
                last[(o.site, o.w)] = o

    def ttl(self, cls, key, live, st, who):
        """The expire time must be the one that the final write (or the last PEXPIREAT) gave."""
        if cls in ('ph', 'eh'):
            allowed = {-1}
            for o in live:
                if o.op == 'pxat':
                    allowed = {o.px} if o.res == 'o' else allowed | {o.px}
        elif st[0] == 'string':
            allowed = {o.px or -1 for o in live if o.op == 'set' and o.val == unpad(st[1])} or {st[2]}
        else:
            allowed = {-1}
        if st[2] not in allowed:
            self.problem('ttl', key, '', who, 'expire time %s, expected %s' % (st[2], sorted(allowed)))


def wait_quiet(inv, timeout):
    """Wait until all nodes are in sync and have the same mm_digest, and each replica has the full stream of its
    primary. Return (result of wait_converged, {member: last INFO})."""
    conns = {}
    infos = {}

    def probe():
        for m in inv.members():
            try:
                if m not in conns:
                    conns[m] = inv.connect(*m, timeout=30.0)
                infos[m] = member_info(conns[m])
            except (OSError, ConnectionError) as e:
                if m in conns:
                    conns.pop(m).close()
                infos.pop(m, None)
                if isinstance(e, AuthError):
                    raise
                return False, '%s: %s' % (label(m), e)
        for m, d in infos.items():
            if m[1] == 'node':
                if d.get('mm_status') != 'ok' or d.get('mm_synced') != '1' or num(d.get('mm_pending_frames')):
                    return False, '%s: mm_status %s, synced %s, pending frames %s' % (
                        label(m), d.get('mm_status'), d.get('mm_synced'), d.get('mm_pending_frames'))
            else:
                b = replica_behind(infos[(m[0], 'node')], d)
                if b is None or b > 0:
                    return False, '%s: %s' % (label(m), 'link down' if b is None else '%d bytes behind' % b)
        ds = {label(m): d['mm_digest'] for m, d in infos.items() if d.get('mm_digest')}
        missing = [label(m) for m in infos if m[1] == 'node' and label(m) not in ds]
        if missing:
            return False, 'no mm_digest on %s' % ', '.join(missing)
        ok, why = groups_equal(ds, [list(ds)], 'mm_digest')
        return ok, why or 'mm_digest %s on %s' % (next(iter(ds.values())), ', '.join(sorted(ds)))

    shown = [time.time()]

    def loud():
        r = probe()
        if not r[0] and time.time() - shown[0] > 10:
            shown[0] = time.time()
            progress('remote check: not converged yet: %s' % r[1], True)
        return r

    res = wait_converged(loud, timeout, need=3, step=0.5)
    for c in conns.values():
        c.close()
    return res, infos


def debug_digests(inv, members):
    """Return {member: DEBUG DIGEST, or None if the node does not permit it}."""
    out = {}
    for m in members:
        c = inv.connect(*m, timeout=600.0)
        r = c.cmd('DEBUG', 'DIGEST')
        out[label(m)] = None if isinstance(r, RErr) else r
        c.close()
    return out


def final_clocks(inv, site, prefix, dump):
    """Return {(key, element): clock} of the final writes of the string keys and the hash fields that all sites write. A
    node can remove the clock of an old field. The field then has the reset clock of the key, which is only an upper
    limit: it is not in the result."""
    want = []
    for k, (t, v, _) in dump.items():
        if re.match(r'^[ct]:', k):
            want.append((k, ''))
        elif k.startswith('h:') and t == 'hash':
            want += [(k, f) for f in v]
    c = inv.connect(site, timeout=60.0)
    out = {}
    for i in range(0, len(want), 200):
        part = want[i:i + 200]
        rs = c.pipe([('MULTIMASTER', 'KEYINFO', prefix + k) + ((f,) if f else ()) for k, f in part])
        for (k, f), r in zip(part, rs):
            if isinstance(r, list):
                d = dict(zip(r[0::2], r[1::2]))
                clock = d.get('element_clock') if f else d.get('value_clock')
                if clock and not (f and clock == d.get('reset_clock')):
                    out[(k, f)] = clock
    c.close()
    return out


def load_sites(paths, inv):
    """Read the head and the events of all histories. They must be of one run, with one file for each site."""
    sites = [Site(p) for p in paths]
    if len({s.head['run'] for s in sites}) != 1:
        raise SetupError('the histories are not of one run: %s' % ', '.join(s.head['run'] for s in sites))
    if len({s.name for s in sites}) != len(sites):
        raise SetupError('two histories are of the same site')
    for s in sites:
        if set(s.head['sites']) != set(inv.names):
            raise SetupError('history %s has other sites than the inventory' % s.path)
    if len({s.head['value_size'] for s in sites}) != 1:
        raise SetupError('the loads had different values of --value-size')
    return sites


def run(a, inv):
    start = time.time()
    sites = load_sites(a.history, inv)
    rid = sites[0].head['run']
    prefix = 'mmt:%s:' % rid
    out = os.path.abspath(a.out)
    base = rd = os.path.join(out, 'remote-check-%s' % rid)
    n = 1
    while os.path.exists(rd):
        n += 1
        rd = '%s-%d' % (base, n)
    c = inv.connect(inv.names[0])
    t = c.cmd('TIME')
    loads = c.pipe([('EXISTS', prefix + 'meta:' + s) for s in inv.names])
    c.close()
    without = sorted({n for n, r in zip(inv.names, loads) if r == 1} - {s.name for s in sites})
    if without:
        raise SetupError('site %s also had a load of run %s: give its history too' % (', '.join(without), rid))
    ttl_end = max((s.t0 + max([x[-1][0] for x in s.clocks.values()] or [0])) / 1e6 + s.head['ttl_short'] for s in sites)
    left = ttl_end + 2 - int(t[0])
    if left > 0:
        progress('remote check: wait %.0f s for the end of the short TTLs' % left, True)
        time.sleep(left)
    progress('remote check: wait for the convergence', True)
    conv, infos = wait_quiet(inv, a.timeout)
    progress('remote check: converged %s after %.1f s: %s' % (conv['ok'], conv['secs'], conv['detail']), True)
    dumps = {}
    errors = {}
    for m in inv.members():
        try:
            c = inv.connect(*m, timeout=120.0)
            dumps[m] = dump_pipelined(c)
            now = int(c.cmd('TIME')[0]) * 1000
            c.close()
        except (OSError, ConnectionError) as e:
            errors[label(m)] = str(e)
    if not dumps:
        raise SetupError('no node gives its data: %s' % errors)
    try:
        dd = debug_digests(inv, list(dumps))
    except (OSError, ConnectionError) as e:
        dd = {'error': str(e)}
    first = next(iter(dumps))
    differ = []
    for m in list(dumps)[1:]:
        ks = sorted(k for k in set(dumps[m]) | set(dumps[first]) if dumps[m].get(k) != dumps[first].get(k))
        if ks:
            differ.append((m, ks))
    total = len(dumps[first])
    mine = {m: {k[len(prefix):]: v for k, v in d.items() if k.startswith(prefix)} for m, d in dumps.items()}
    dumps_first = dumps[first]
    clocks = final_clocks(inv, first[0], prefix, mine[first]) if first[1] == 'node' else {}
    ck = Checker(sites, mine, clocks, now, sites[0].head['value_size'])
    if not conv['ok']:
        ck.problem('not-converged', None, '', '', 'after %.0f s: %s' % (conv['secs'], conv['detail']))
    for m, e in errors.items():
        ck.problem('no-data', None, '', m, e)
    for m, ks in differ:
        ck.problem('difference', None, '', label(m), '%d keys differ from %s, first: %s' % (
            len(ks), label(first), '; '.join('%s: %.80s / %.80s' % (k, dumps[m].get(k), dumps_first.get(k))
                                             for k in ks[:3])))
    vals = {k: v for k, v in dd.items() if v and k != 'error'}
    if len(set(vals.values())) > 1:
        ck.problem('digest', None, '', '', 'DEBUG DIGEST differs: %s' % vals)
    for s in sites:
        if not s.complete():
            ck.doubt('history', None, '', s.name, 'the history is not complete: last line %s, %d writes, %d torn '
                     'lines' % (s.end, s.lines, s.torn))
        if s.unmeasured:
            ck.doubt('clock', None, '', s.name, 'the clock of %s was never measured: the check permits 1 s' %
                     ', '.join(s.unmeasured))
        if s.misses:
            ck.doubt('read', None, '', s.name, '%d reads did not give the last OK write of a key with one '
                     'writer, first: %s' % (len(s.misses), s.misses[0]))
    div = found_divergences(sites, infos)
    if div:
        ck.doubt('divergence', None, '', '', 'nodes found or repaired a divergence of the data since the start of the '
                 'load (see their logs): %s' % ', '.join(div))
    parts = sum(os.path.getsize(s.path) for s in sites) // PART_BYTES + 1
    seen = set()
    for p in range(parts):
        by = {}
        for s in sites:
            for o in read_ops(s, p, parts):
                by.setdefault(o.key, []).append(o)
        for k, ops in by.items():
            ops.sort(key=lambda o: ck.sites[o.site].t0 + o.ti)
            ck.key(k, ops)
            ck.memo.clear()
        seen.update(by)
    for k in sorted(set().union(*mine.values()) - seen):
        if not k.startswith('meta:'):
            ck.garbage(k, '', [label(m) for m in mine if k in mine[m]], 'no write of the histories made this key')
    if ck.bad_clocks:
        ck.doubt('clock', None, '', '', '%d writes have a clock that is not in the range that the load host '
                 'measured (a step of a node clock?)' % ck.bad_clocks)
    return report(ck, conv, dd, infos, sites, rd, out, start, total, len(set().union(*mine.values())), clocks)


def found_divergences(sites, infos):
    """Return a text for each node that found a divergence of the data since the start of the loads. The nodes repair a
    divergence themselves, so the data can be equal at the check. A restart sets the count of a node to 0."""
    out = []
    for m, d in infos.items():
        last, new = 0, 0
        for s in sites:
            if s.name == m[0]:
                for _, e in s.events:
                    if e.get('site') == m[0] and e['kind'] == 'restart':
                        last = 0
                    elif e.get('site') == m[0] and e['kind'] == 'divergences':
                        if e['before'] is not None:
                            new += max(0, e['count'] - e['before'])
                        last = e['count']
        new += max(0, divergences(d) - last)
        if new and m[1] == 'node':
            out.append('%s: %d' % (label(m), new))
    return out


def report(ck, conv, dd, infos, sites, rd, out, start, total, keys, clocks):
    """Write summary.json, summary.txt, problems.jsonl and the line of results.jsonl. Return the exit code."""
    verdict = 'FAIL' if ck.problems else 'CHECK' if ck.doubts else 'PASS'
    os.makedirs(rd)
    with open(os.path.join(rd, 'problems.jsonl'), 'w') as f:
        for what, rows in (('problem', ck.problems), ('doubtful', ck.doubts)):
            for p in rows:
                f.write(json.dumps(dict(p, what=what)) + '\n')
    kinds = collections.Counter(p['kind'] for p in ck.problems)
    dds = {v for v in dd.values() if v}
    S = {'mode': 'remote-check', 'run': rd, 'verdict': verdict, 'run_id': sites[0].head['run'],
         'histories': [s.path for s in sites], 'converged': conv['ok'], 'converge_s': round(conv['secs'], 1),
         'converge_detail': conv['detail'], 'mm_digest': {label(m): d.get('mm_digest') for m, d in infos.items()},
         'debug_digest': dd, 'keys': total, 'keys_of_run': keys, 'exact_final_clocks': len(clocks),
         'counts': dict(ck.n), 'lost': ck.n['lost'], 'doubtful': ck.n['doubtful'],
         'wrong_counters': ck.n['wrong counters'], 'problems': dict(kinds), 'n_doubts': len(ck.doubts),
         'events': {s.name: [dict(e, at=results.now_iso((s.t0 + t) / 1e6)) for t, e in s.events
                             if e['kind'] in ('restart', 'status')][:200] for s in sites}}
    lines = ['mmtorture remote check, run %s, histories of %s' % (S['run_id'], ', '.join(s.name for s in sites)),
             'result: %s' % verdict,
             'converged: %s after %.1f s (%s)' % (conv['ok'], conv['secs'], conv['detail']),
             'DEBUG DIGEST: %s' % ('the nodes do not permit it' if not dds else
                                   'the same on %d nodes' % len(dd) if len(dds) == 1 else dd),
             'data: %d keys compared on %d nodes and replicas, %d of this run' % (total, len(ck.dumps), keys)]
    for k in sorted(ck.n):
        lines.append('  %-52s %d' % (k, ck.n[k]))
    lines += ['lost writes: %d' % ck.n['lost'], 'wrong counters: %d' % ck.n['wrong counters'],
              'doubtful writes: %d' % ck.n['doubtful'], 'problems: %s' % (dict(kinds) or 'none')]
    for name, rows in (('PROBLEM', ck.problems), ('DOUBTFUL', ck.doubts)):
        for p in rows[:SHOW]:
            on = p['on'] if isinstance(p['on'], str) else ', '.join(p['on'])
            what = ' '.join(x for x in (name, p['kind'], p['key'], p['element']) if x)
            lines.append('%s [%s] %s' % (what, on, p['msg']))
        if len(rows) > SHOW:
            lines.append('%s: %d more in problems.jsonl' % (name, len(rows) - SHOW))
    results.write_summary(rd, S, '\n'.join(lines))
    results.record(out, 'remote-check', rd, verdict, start,
                   {k: S[k] for k in ('run_id', 'converged', 'converge_s', 'keys_of_run', 'lost', 'wrong_counters',
                                      'doubtful', 'problems')})
    print('\n'.join(lines))
    print('files: %s' % rd)
    return {'PASS': 0, 'FAIL': 1, 'CHECK': 4}[verdict]
