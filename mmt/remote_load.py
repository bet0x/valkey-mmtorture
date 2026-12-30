# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""The load of the remote mode: writes to the node of one site, and a history file with each write and its result.

History file (text, fields with a tab between them):
  H <JSON>                             first line: run, site, sites, t0 (unix time in microseconds), options
  O w ti dur op key el val px res r clk   one write: worker, start (microseconds after t0), duration, command, key
                                       without the prefix mmt:<run>:, element, value or increment, expire time (unix
                                       ms), result (o OK, e refused by the node, u not known), reply, exact clock
  C site ti lo hi                      clock of the node of a site minus the clock of this host, in microseconds: the
                                       true value is from lo to hi
  V ti <JSON>                          an event: lost connection, connection again, restart, mm_status change
  M ti key want got                    a read of a key with one writer did not give its last OK write
  E <JSON>                             last line: the counts. Without it, the history is not complete
"""
import collections
import json
import math
import os
import random
import signal
import sys
import threading
import time

from . import results
from .common import AuthError, RErr, num, progress
from .remote import NAME_RE, SetupError, member_info

REFUSED = ('MMQUEUEFULL', 'MMISOLATED', 'MMCLOCKSKEW', 'LOADING', 'OOM', 'READONLY', 'MISCONF', 'NOREPLICAS',
           'MASTERDOWN', 'NOPERM', 'NOAUTH', 'BUSY', 'WRONGTYPE', 'CLUSTERDOWN')
FORMAT = 1

MIX = (('o_set', 20), ('o_del', 4), ('p_set', 5), ('e_set', 3), ('eh_set', 2), ('c_set', 14), ('c_del', 3),
       ('t_set', 4), ('x_set', 2), ('n_incr', 11), ('nh_incr', 4), ('h_shared', 5), ('h_shared_del', 1), ('h_own', 3),
       ('h_own_del', 1), ('s_add', 4), ('s_rem', 2), ('l_push', 4), ('oh_set', 2), ('os_add', 2), ('os_rem', 1),
       ('ol_push', 1), ('own_del', 1), ('ph_set', 1))


def add_args(p):
    p.add_argument('--site', required=True, help='site of the inventory: the load writes only to its node')
    p.add_argument('--run', required=True, help='run ID, the same on all load hosts and new for each run')
    p.add_argument('--duration', type=float, required=True, help='seconds')
    p.add_argument('--rate', type=float, required=True, help='commands per second, all workers together')
    p.add_argument('--workers', type=int, default=16, help='connections; one command at a time on each')
    p.add_argument('--keys', type=int, default=2000, help='string keys with this site as the only writer')
    p.add_argument('--shared-keys', type=int, default=200, help='keys of each type that all sites write')
    p.add_argument('--value-size', type=int, default=100, help='bytes of a string value')
    p.add_argument('--reads', type=float, default=0.2, help='part of the commands that are reads (0 to 0.9)')
    p.add_argument('--ttl-short', type=float, default=20.0, help='seconds: these keys end before the check')
    p.add_argument('--ttl-long', type=float, default=86400.0, help='seconds: must be longer than the test')
    p.add_argument('--op-timeout', type=float, default=20.0,
                   help='seconds without a reply until the result of a write is "not known"')
    p.add_argument('--beacon', type=float, default=0.2, help='seconds between two writes for the visibility time')
    p.add_argument('--poll', type=float, default=0.01, help='seconds between two reads of the beacon at each site')
    p.add_argument('--settle', type=float, default=120.0,
                   help='seconds after the load to write again the keys with a delete of unknown result')
    p.add_argument('--seed', type=int, default=None)
    p.add_argument('--out', default='runs', help='output directory')


class Hist:
    """Latency histogram with 16 buckets for each factor of 2 (error of at most 5%)."""

    def __init__(self):
        self.b = collections.Counter()
        self.n = 0
        self.max = 0.0

    def add(self, sec):
        self.b[int(math.log2(max(sec * 1e6, 1.0)) * 16)] += 1
        self.n += 1
        if sec > self.max:
            self.max = sec

    def merge(self, o):
        self.b.update(o.b)
        self.n += o.n
        self.max = max(self.max, o.max)

    def ms(self, p):
        need = max(1, math.ceil(self.n * p))
        for k in sorted(self.b):
            need -= self.b[k]
            if need <= 0:
                return round(min(2 ** ((k + 1) / 16.0) / 1000.0, self.max * 1000), 3)
        return 0.0

    def summary(self):
        return {'n': self.n, 'p50_ms': self.ms(.5), 'p99_ms': self.ms(.99), 'p999_ms': self.ms(.999),
                'max_ms': round(self.max * 1000, 3)}


class History:
    """The history file. All threads add lines; flush() writes them, each second and at the end. now() is the wall time
    of the start plus the monotonic time, thus a step of the clock of the host does not change the order."""

    def __init__(self, path, head):
        self.t0 = time.time()
        self.m0 = time.monotonic()
        self.f = open(path, 'x', encoding='utf-8')
        self.lock = threading.Lock()
        self.buf = []
        self.counts = collections.Counter()
        self.f.write('H\t%s\n' % json.dumps(dict(head, t0=int(self.t0 * 1e6)), sort_keys=True))
        self.f.flush()

    def us(self):
        return int((time.monotonic() - self.m0) * 1e6)

    def unix_ms(self):
        return int(self.t0 * 1000 + self.us() / 1000)

    def add(self, kind, *fields):
        with self.lock:
            self.counts[kind] += 1
            self.buf.append('%s\t%s\n' % (kind, '\t'.join('' if x is None else str(x) for x in fields)))

    def flush(self):
        with self.lock:
            b, self.buf = self.buf, []
            self.f.write(''.join(b))
            self.f.flush()

    def close(self):
        self.flush()
        self.f.write('E\t%s\n' % json.dumps({k: self.counts[k] for k in 'OCVM'}))
        self.f.flush()
        os.fsync(self.f.fileno())
        self.f.close()


class Load:
    """The state that the threads of one load share."""

    def __init__(self, a, inv, hist):
        self.a = a
        self.inv = inv
        self.h = hist
        self.stop = threading.Event()
        self.done = threading.Event()
        self.lock = threading.Lock()
        self.secs = {}
        self.lat = {}
        self.vis = {s: Hist() for s in inv.names if s != a.site}
        self.vis_sec = {s: {} for s in self.vis}
        self.err = collections.Counter()
        self.failures = []
        self.beacons = {}
        self.beacon_seq = 0
        self.skipped = 0

    def event(self, kind, **kw):
        self.h.add('V', self.h.us(), json.dumps(dict(kw, kind=kind), sort_keys=True))
        progress('remote load %s: %s %s' % (self.a.site, kind, ' '.join('%s=%s' % x for x in sorted(kw.items()))), True)

    def sample(self, name, res, sec):
        """Count one command: its latency, and the totals of this second."""
        s = int(self.h.us() / 1e6)
        with self.lock:
            row = self.secs.setdefault(s, [0, 0, 0, 0.0])
            row['oeu'.index(res)] += 1
            row[3] = max(row[3], sec)
            if res == 'o':
                self.lat.setdefault(name, Hist()).add(sec)


class Client:
    """One connection to the node of the site, with a new connection after each failure."""

    def __init__(self, L, w):
        self.L = L
        self.w = w
        self.c = None
        self.wait = 0.1
        self.lost = False

    def up(self):
        """Connect if there is no connection. Return False after a failure (and a short wait)."""
        if self.c is not None:
            return True
        try:
            self.c = self.L.inv.connect(self.L.a.site, 'node', self.L.a.op_timeout, connect_timeout=3.0)
        except AuthError:
            raise
        except (OSError, ConnectionError):
            time.sleep(self.wait)
            self.wait = min(1.0, self.wait * 2)
            return False
        if self.lost:
            self.L.event('connected-again', worker=self.w)
        self.lost = False
        self.wait = 0.1
        return True

    def drop(self, why):
        if self.c is not None:
            self.c.close()
            self.c = None
        self.lost = True
        self.L.event('connection-lost', worker=self.w, why=str(why)[:120])

    def write(self, op, key, el, val, px, cmd, info=None, check=None):
        """Send one write and record it. info is the element of a KEYINFO read in the same pipeline, which gives the
        exact clock of the write; check is a read of the value after it (see Worker.clocked). Return (result, reply)."""
        L = self.L
        cmds = [cmd]
        full = cmd[1]
        if info is not None:
            cmds.append(('MULTIMASTER', 'KEYINFO', full) + ((info,) if info else ()))
        if check is not None:
            cmds.append(check)
        t0 = L.h.us()
        res, r, clk, t1 = 'u', None, None, None
        try:
            self.c.send(cmds)
            r = self.c.read()
            t1 = L.h.us()
            if isinstance(r, RErr):
                word = r.split(' ', 1)[0]
                res = 'e' if word in REFUSED else 'u'
                with L.lock:
                    L.err[word] += 1
            else:
                res = 'o'
        except (OSError, ConnectionError) as e:
            t1 = L.h.us()
            self.drop(e)
        if res == 'o' and len(cmds) > 1:
            try:
                rest = [self.c.read() for _ in cmds[1:]]
                if check is None or rest[1] == cmd[-1 if op == 'hset' else 2]:
                    clk = own_clock(rest[0], info)
            except (OSError, ConnectionError) as e:
                self.drop(e)
        elif res != 'o' and self.c is not None and len(cmds) > 1:
            try:
                for _ in cmds[1:]:
                    self.c.read()
            except (OSError, ConnectionError) as e:
                self.drop(e)
        L.h.add('O', self.w, t0, t1 - t0, op, key, el, val, px, res, r if isinstance(r, int) else None, clk)
        L.sample(op, res, (t1 - t0) / 1e6)
        if res == 'e':
            time.sleep(0.05)
        return res, r


def own_clock(r, el):
    """Return the clock of the last write of a key (or of its element el) from a KEYINFO reply if this node made that
    write, else None."""
    if not isinstance(r, list):
        return None
    d = dict(zip(r[0::2], r[1::2]))
    if el:
        return d.get('element_clock') or None if d.get('element_local') == 1 else None
    return d.get('clock') or None if d.get('local') == 1 else None


class Worker(threading.Thread):
    """Sends one command at a time. Each key (also a key that all sites write) has one worker at each site: thus the
    order of the writes of a site to a key is certain. Keys with one writer in the full mesh have the site in their
    name."""

    def __init__(self, L, w):
        threading.Thread.__init__(self, name='worker-%d' % w, daemon=True)
        a = L.a
        self.L = L
        self.w = w
        self.cl = Client(L, w)
        self.rnd = random.Random('%s/%s/%s/%d' % (a.seed, a.run, a.site, w))
        self.pre = 'mmt:%s:' % a.run
        self.own = range(w, a.keys, a.workers)
        self.coll = range(w, max(a.workers, a.keys // 20), a.workers)
        self.shared = range(w, a.shared_keys, a.workers)
        self.n = 0
        self.last = {}
        self.unsure = set()
        self.todo = collections.deque()
        self.names = [m[0] for m in MIX]
        self.weights = [m[1] for m in MIX]
        self.late = 0

    def tag(self):
        self.n += 1
        return '%s.%d.%d' % (self.L.a.site, self.w, self.n)

    def val(self, tag):
        return pad(tag, self.L.a.value_size)

    def px(self, sec):
        return self.L.h.unix_ms() + int(sec * 1000)

    def do(self, op, key, el, val, px, cmd, info=None, check=None):
        """Write; if the result is not known, plan the writes that make the state of the key certain again."""
        res, r = self.cl.write(op, key, el, val, px, cmd, info, check)
        if res == 'u':
            self.unsure.add((key, el))
            if op == 'del':
                self.unsure.add((key, ''))
            if op in ('del', 'hdel', 'sadd', 'srem', 'pxat'):
                self.todo.append((op, key, el))
        return res, r

    def set(self, key, px=None, exact=False):
        t = self.tag()
        full = self.pre + key
        v = self.val(t)
        cmd = ('SET', full, v) + (('PXAT', px) if px else ())
        chk = ('GET', full) if exact and (key, '') in self.unsure else None
        res, _ = self.do('set', key, '', t, px, cmd, '' if exact else None, chk)
        return res, t

    def delete(self, key, exact=False):
        ex = exact and (key, '') not in self.unsure
        return self.do('del', key, '', '', None, ('DEL', self.pre + key), '' if ex else None)

    def hset(self, key, f, exact=False):
        t = self.tag()
        full = self.pre + key
        chk = ('HGET', full, f) if exact and (key, f) in self.unsure else None
        return self.do('hset', key, f, t, None, ('HSET', full, f, t), f if exact else None, chk)

    def hdel(self, key, f, exact=False):
        ex = exact and (key, f) not in self.unsure
        return self.do('hdel', key, f, '', None, ('HDEL', self.pre + key, f), f if ex else None)

    def sadd(self, key, m):
        return self.do('sadd', key, m, '', None, ('SADD', self.pre + key, m))

    def srem(self, key, m):
        return self.do('srem', key, m, '', None, ('SREM', self.pre + key, m))

    def push(self, key):
        t = self.tag()
        return self.do('push', key, t, '', None, ('RPUSH', self.pre + key, t))

    def pxat(self, key, px):
        return self.do('pxat', key, '', '', px, ('PEXPIREAT', self.pre + key, px))

    def settle(self, op, key, el):
        """Write again after an unknown result of a delete, a set member or a TTL. A later write with OK then says what
        the state must be, thus the check has no doubt about it."""
        cls = key.split(':', 1)[0]
        if op == 'del' and cls in ('oh', 'os', 'ol'):
            if cls == 'oh':
                self.hset(key, 'f0')
            elif cls == 'os':
                self.sadd(key, 'm0')
            else:
                self.push(key)
            if self.cl.c is not None:
                self.delete(key)
        elif op == 'del':
            self.write_known(key)
        elif op == 'hdel':
            self.hset(key, el, cls == 'h')
        elif op in ('sadd', 'srem'):
            self.srem(key, el)
            if self.cl.c is not None:
                self.sadd(key, el)
        elif op == 'pxat':
            self.hset(key, 'f0')
            if self.cl.c is not None:
                self.pxat(key, self.px(self.L.a.ttl_short if cls == 'eh' else self.L.a.ttl_long))

    def write_known(self, key):
        """SET of a key of the classes o and c. For a key with one writer, keep the value for the reads."""
        res, t = self.set(key, exact=key[0] == 'c')
        if key[0] == 'o':
            self.last[key] = t if res == 'o' else self.last.get(key) if res == 'e' else None

    def step(self, name):
        a, rnd, site = self.L.a, self.rnd, self.L.a.site
        cls, _, what = name.partition('_')
        if cls == 'o':
            key = 'o:%s:%d' % (site, rnd.choice(self.own))
            if what == 'set':
                self.write_known(key)
            else:
                res, r = self.delete(key)
                if res == 'o' and r == 0 and self.last.get(key):
                    self.L.h.add('M', self.L.h.us(), key, self.last[key], '(DEL gave 0)')
                if res != 'e':
                    self.last[key] = '' if res == 'o' else None
        elif cls == 'p':
            self.set('p:%s:%d' % (site, rnd.choice(self.own)), self.px(a.ttl_long))
        elif cls == 'e':
            self.set('e:%s:%d-%d' % (site, self.w, self.n), self.px(a.ttl_short * rnd.uniform(.2, 1)))
        elif cls == 'eh':
            key = 'eh:%s:%d-%d' % (site, self.w, self.n)
            if self.hset(key, 'f0')[0] == 'o':
                self.pxat(key, self.px(a.ttl_short * rnd.uniform(.2, 1)))
        elif cls == 'c':
            key = 'c:%d' % rnd.choice(self.shared)
            self.set(key, exact=True) if what == 'set' else self.delete(key, exact=True)
        elif cls == 't':
            self.set('t:%d' % rnd.choice(self.shared), self.px(a.ttl_long), exact=True)
        elif cls == 'x':
            self.set('x:%d' % rnd.choice(self.shared), self.px(a.ttl_short * rnd.uniform(.2, 1)))
        elif cls == 'n':
            key, by = 'n:%d' % rnd.choice(self.shared), rnd.choice((1, 1, 2, 5, 9, -1, -3))
            self.do('incr', key, '', by, None, ('INCRBY', self.pre + key, by))
        elif cls == 'nh':
            key, f, by = 'nh:%d' % rnd.choice(self.shared), 'f%d' % rnd.randrange(5), rnd.choice((1, 2, 7, -1))
            self.do('hincr', key, f, by, None, ('HINCRBY', self.pre + key, f, by))
        elif cls == 'h':
            key = 'h:%d' % rnd.choice(self.shared)
            f = ('g%d' if what.startswith('shared') else site + '.%d') % rnd.randrange(5)
            self.hdel(key, f, True) if what.endswith('del') else self.hset(key, f, True)
        elif cls == 's':
            key, m = 's:%d' % rnd.choice(self.shared), '%s.%d' % (site, rnd.randrange(20))
            self.sadd(key, m) if what == 'add' else self.srem(key, m)
        elif cls == 'l':
            self.push('l:%d' % rnd.choice(self.shared))
        elif cls == 'oh':
            self.hset('oh:%s:%d' % (site, rnd.choice(self.coll)), 'f%d' % rnd.randrange(10))
        elif cls == 'os':
            key, m = 'os:%s:%d' % (site, rnd.choice(self.coll)), 'm%d' % rnd.randrange(20)
            self.sadd(key, m) if what == 'add' else self.srem(key, m)
        elif cls == 'ol':
            self.push('ol:%s:%d' % (site, rnd.choice(self.coll)))
        elif cls == 'own':
            self.delete('%s:%s:%d' % (rnd.choice(('oh', 'os', 'ol')), site, rnd.choice(self.coll)))
        elif cls == 'ph':
            key = 'ph:%s:%d' % (site, rnd.choice(self.coll))
            if self.hset(key, 'f%d' % rnd.randrange(10))[0] == 'o':
                self.pxat(key, self.px(a.ttl_long))

    def read(self):
        """Read a key with one writer. The node must give the last write that got OK."""
        key = 'o:%s:%d' % (self.L.a.site, self.rnd.choice(self.own))
        t0 = time.monotonic()
        try:
            r = self.cl.c.cmd('GET', self.pre + key)
        except (OSError, ConnectionError) as e:
            self.cl.drop(e)
            self.L.sample('get', 'u', time.monotonic() - t0)
            return
        if isinstance(r, RErr):
            self.L.sample('get', 'e', time.monotonic() - t0)
            time.sleep(0.05)
            return
        self.L.sample('get', 'o', time.monotonic() - t0)
        want = self.last.get(key)
        got = unpad(r) if r is not None else ''
        if want is not None and got != want:
            self.L.h.add('M', self.L.h.us(), key, want or '(absent)', got or '(absent)')

    def run(self):
        try:
            self.loop()
        except Exception as e:
            self.L.failures.append('%s: %s: %s' % (self.name, type(e).__name__, e))
            self.L.stop.set()

    def loop(self):
        L, a = self.L, self.L.a
        gap = a.workers / a.rate
        nxt = time.monotonic() + self.rnd.random() * gap
        while not L.stop.is_set():
            d = nxt - time.monotonic()
            if d > 0:
                L.stop.wait(d)
                continue
            if d < -1.0:
                self.late += int(-d / gap)
                nxt = time.monotonic()
            nxt += gap
            if not self.cl.up():
                continue
            if self.todo:
                self.settle(*self.todo.popleft())
            elif self.rnd.random() < a.reads:
                self.read()
            else:
                self.step(self.rnd.choices(self.names, self.weights)[0])
        end = time.monotonic() + a.settle
        while self.todo and time.monotonic() < end:
            if self.cl.up():
                self.settle(*self.todo.popleft())


def pad(tag, size):
    """Return the string value of a tag: the tag, '|' and 'x' up to size bytes."""
    return tag + '|' + 'x' * max(0, size - len(tag) - 1)


def unpad(v):
    return v.split('|', 1)[0]


class Beacon(threading.Thread):
    """Writes the key b:<site> at a fixed interval, for the visibility time."""

    def __init__(self, L):
        threading.Thread.__init__(self, name='beacon', daemon=True)
        self.L = L

    def run(self):
        L = self.L
        cl = Client(L, L.a.workers)
        key = 'b:%s' % L.a.site
        try:
            while not L.stop.wait(L.a.beacon):
                if not cl.up():
                    continue
                n = L.beacon_seq + 1
                tag = '%s.%d.%d' % (L.a.site, L.a.workers, n)
                L.beacons[n] = time.monotonic()
                L.beacon_seq = n
                cl.write('set', key, '', tag, None, ('SET', 'mmt:%s:%s' % (L.a.run, key), pad(tag, L.a.value_size)))
        except Exception as e:
            L.failures.append('beacon: %s: %s' % (type(e).__name__, e))
            L.stop.set()


class Prober(threading.Thread):
    """Reads the beacon at another site each --poll seconds without a wait for the replies. The node executes a read
    about half a round trip before its reply arrives here. Thus the visibility time of a write is the middle of the
    first read that shows it (or a newer one), minus the start of the write. It uses only the clock of this host. The
    error is at most half a round trip, plus the poll interval."""

    def __init__(self, L, site):
        threading.Thread.__init__(self, name='prober-%s' % site, daemon=True)
        self.L = L
        self.site = site
        self.seen = 0
        self.rtt = Hist()

    def got(self, r, sent, now):
        if not isinstance(r, str) or isinstance(r, RErr):
            return
        n = int(unpad(r).rsplit('.', 1)[1])
        mid = (sent + now) / 2
        for k in range(self.seen + 1, n + 1):
            t = self.L.beacons.get(k)
            if t is None:
                continue
            d = max(0.0, mid - t)
            sec = int(t - self.L.h.m0)
            self.L.vis[self.site].add(d)
            row = self.L.vis_sec[self.site]
            row[sec] = max(row.get(sec, 0.0), d)
        self.seen = max(self.seen, n)

    def run(self):
        L = self.L
        cmd = ('GET', 'mmt:%s:b:%s' % (L.a.run, L.a.site))
        while not L.done.is_set():
            c = None
            try:
                c = L.inv.connect(self.site, 'node', 10.0, connect_timeout=3.0)
                sent = collections.deque()
                nxt = time.monotonic()
                while not L.done.is_set():
                    now = time.monotonic()
                    if now >= nxt and len(sent) < 2000:
                        c.send([cmd])
                        sent.append(time.monotonic())
                        nxt = max(nxt + L.a.poll, now)
                    if sent and now - sent[0] > 15.0:
                        raise ConnectionError('no reply for 15 s')
                    if sent and c.readable(max(0.0, nxt - time.monotonic())):
                        r = c.read()
                        now = time.monotonic()
                        t = sent.popleft()
                        self.rtt.add(now - t)
                        self.got(r, t, now)
                    elif not sent:
                        time.sleep(max(0.0, nxt - time.monotonic()))
            except (OSError, ConnectionError):
                L.done.wait(0.5)
            except Exception as e:
                L.failures.append('%s: %s: %s' % (self.name, type(e).__name__, e))
                return
            finally:
                if c is not None:
                    c.close()


def divergences(info):
    """Return the number of divergences that a node found or repaired since its start."""
    return num(info.get('mm_divergence_detected')) + num(info.get('mm_divergence_repairs'))


class Monitor(threading.Thread):
    """Each second: the clock of the node of one site against the clock of this host, its run ID and its mm_status."""

    def __init__(self, L, site):
        threading.Thread.__init__(self, name='monitor-%s' % site, daemon=True)
        self.L = L
        self.site = site
        self.run_id = None
        self.state = None
        self.div = None

    def clock(self, c):
        """The node reads its clock between the send and the reply. Use the sample with the shortest round trip."""
        best = None
        for _ in range(3):
            a = self.L.h.us()
            r = c.cmd('TIME')
            b = self.L.h.us()
            if isinstance(r, list) and (best is None or b - a < best[1] - best[0]):
                best = (a, b, int(r[0]) * 1000000 + int(r[1]))
        if best:
            a, b, t = best
            base = int(self.L.h.t0 * 1e6)
            self.L.h.add('C', self.site, (a + b) // 2, t - base - b, t - base - a + 1)

    def change(self, state):
        if state != self.state:
            self.L.event('status', site=self.site, state=state, before=self.state)
            self.state = state

    def run(self):
        L = self.L
        c = None
        while True:
            last = L.done.is_set()
            try:
                if c is None:
                    c = L.inv.connect(self.site, 'node', 10.0, connect_timeout=3.0)
                self.clock(c)
                d = member_info(c)
                rid = d.get('run_id')
                if self.run_id and rid != self.run_id:
                    L.event('restart', site=self.site, uptime_s=d.get('uptime_in_seconds'))
                self.run_id = rid
                self.change(d.get('mm_status'))
                n = divergences(d)
                if n != self.div:
                    if self.div is not None or n:
                        L.event('divergences', site=self.site, count=n, before=self.div)
                    self.div = n
            except (OSError, ConnectionError):
                if c is not None:
                    c.close()
                c = None
                self.change('unreachable')
            except Exception as e:
                L.failures.append('%s: %s: %s' % (self.name, type(e).__name__, e))
                return
            if last:
                if c is not None:
                    c.close()
                return
            L.done.wait(1.0)


def prepare(a, inv):
    """Check the options and the node of the site, and claim the run ID for this site."""
    if a.site not in inv.names:
        raise SetupError('site %s is not in the inventory (%s)' % (a.site, ', '.join(inv.names)))
    if not NAME_RE.match(a.run):
        raise SetupError('--run must match %s' % NAME_RE.pattern)
    if min(a.duration, a.rate, a.workers, a.beacon, a.poll, a.op_timeout, a.ttl_short) <= 0 or not 0 <= a.reads <= .9:
        raise SetupError('an option has a value that is not in its range')
    if a.keys < a.workers or a.shared_keys < a.workers:
        raise SetupError('--keys and --shared-keys must be at least --workers')
    if a.ttl_long < a.duration + 3600:
        raise SetupError('--ttl-long must be at least --duration + 3600')
    try:
        c = inv.connect(a.site)
        d = member_info(c)
        if d.get('multi_master') != '1':
            raise SetupError('the node of site %s is not a multi-master node' % a.site)
        info = c.cmd('MULTIMASTER', 'KEYINFO', 'mmt:%s:meta:%s' % (a.run, a.site))
        if isinstance(info, RErr):
            raise SetupError('MULTIMASTER KEYINFO: %s' % info)
        r = c.cmd('SET', 'mmt:%s:meta:%s' % (a.run, a.site), results.now_iso(), 'NX')
        c.close()
    except AuthError:
        raise
    except (OSError, ConnectionError) as e:
        raise SetupError('node of site %s: %s' % (a.site, e))
    if r != 'OK':
        raise SetupError('run %s of site %s is already on the nodes: use a new --run' % (a.run, a.site))


def run(a, inv):
    start = time.time()
    sys.setswitchinterval(0.0002)
    a.seed = a.seed if a.seed is not None else random.randrange(1 << 30)
    out = os.path.abspath(a.out)
    rd = os.path.join(out, 'remote-load-%s-%s' % (a.run, a.site))
    if os.path.exists(rd):
        raise SetupError('%s exists: use a new --run' % rd)
    prepare(a, inv)
    os.makedirs(rd)
    opts = {k: getattr(a, k) for k in ('duration', 'rate', 'workers', 'keys', 'shared_keys', 'value_size', 'reads',
                                       'ttl_short', 'ttl_long', 'op_timeout', 'beacon', 'poll', 'seed')}
    path = os.path.join(rd, 'history-%s-%s.tsv' % (a.run, a.site))
    h = History(path, dict(opts, format=FORMAT, run=a.run, site=a.site, sites=inv.names))
    L = Load(a, inv, h)
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: L.stop.set())
    monitors = [Monitor(L, s) for s in inv.names]
    probers = [Prober(L, s) for s in L.vis]
    writers = [Worker(L, w) for w in range(a.workers)] + [Beacon(L)]
    for t in monitors + probers:
        t.start()
    time.sleep(1.0)
    for t in writers:
        t.start()
    progress('remote load %s run %s: started, %g/s for %g s, history %s' % (
        a.site, a.run, a.rate, a.duration, path), True)
    end = time.monotonic() + a.duration
    shown = 0
    while not L.stop.wait(min(1.0, max(0.01, end - time.monotonic()))):
        h.flush()
        now = int(h.us() / 1e6)
        if now - shown >= 10:
            with L.lock:
                rows = [L.secs.get(s, [0, 0, 0, 0.0]) for s in range(shown, now)]
            progress('remote load %s: %d s, OK %.0f/s, refused %d, unknown %d, max %.0f ms' % (
                a.site, now, sum(r[0] for r in rows) / len(rows), sum(r[1] for r in rows), sum(r[2] for r in rows),
                max(r[3] for r in rows) * 1000), True)
            shown = now
        if time.monotonic() >= end:
            break
    interrupted = time.monotonic() < end - 0.5
    L.stop.set()
    limit = time.monotonic() + a.settle + 2 * a.op_timeout
    for t in writers:
        t.join(max(0.1, limit - time.monotonic()))
    if any(t.is_alive() for t in writers):
        L.failures.append('a writer did not stop')
    limit = time.monotonic() + 10
    while time.monotonic() < limit and any(p.seen < L.beacon_seq for p in probers):
        time.sleep(0.05)
    L.done.set()
    for t in monitors + probers:
        t.join(20)
    if not L.failures:
        h.close()
    else:
        h.flush()
    return report(a, L, h, writers, probers, rd, path, opts, start, interrupted, out)


def report(a, L, h, writers, probers, rd, path, opts, start, interrupted, out):
    """Write summary.json, summary.txt, timeline.tsv and the line of results.jsonl. Return the exit code."""
    tot = [sum(r[i] for r in L.secs.values()) for i in range(3)]
    unsettled = sum(len(w.todo) for w in writers if isinstance(w, Worker))
    late = sum(w.late for w in writers if isinstance(w, Worker))
    every = Hist()
    for x in L.lat.values():
        every.merge(x)
    vis = {}
    for p in probers:
        vis[p.site] = dict(L.vis[p.site].summary(), rtt_p50_ms=p.rtt.ms(.5), not_seen=max(0, L.beacon_seq - p.seen))
    with open(os.path.join(rd, 'timeline.tsv'), 'w') as f:
        sites = sorted(L.vis_sec)
        head = ['second', 'ok', 'refused', 'unknown', 'max_ms'] + ['visible_max_ms_' + s for s in sites]
        f.write('\t'.join(head) + '\n')
        for s in range(max(L.secs or [0]) + 1):
            r = L.secs.get(s, [0, 0, 0, 0.0])
            f.write('\t'.join(['%d\t%d\t%d\t%d\t%.1f' % (s, r[0], r[1], r[2], r[3] * 1000)] +
                              ['%.1f' % (L.vis_sec[x][s] * 1000) if s in L.vis_sec[x] else '-' for x in sites]) + '\n')
    bad = L.failures or tot[1] or tot[2] or h.counts['M'] or unsettled or interrupted or late
    S = {'mode': 'remote-load', 'run': rd, 'verdict': 'ERROR' if L.failures else 'CHECK' if bad else 'PASS',
         'site': a.site, 'run_id': a.run, 'history': path, 'options': opts, 'ok': tot[0], 'refused': tot[1],
         'unknown': tot[2], 'errors': dict(L.err), 'writes_in_history': h.counts['O'], 'commands_not_sent': late,
         'read_mismatches': h.counts['M'], 'unsettled': unsettled, 'interrupted': interrupted, 'failures': L.failures,
         'latency': every.summary(), 'latency_by_command': {k: v.summary() for k, v in sorted(L.lat.items())},
         'visibility': vis}
    lines = ['mmtorture remote load, run %s, site %s' % (a.run, a.site),
             'result: %s (the load only; "remote check" examines the data)' % S['verdict'],
             'commands: OK %d, refused %d, unknown result %d, not sent because the node was slow or away %d' % (
                 tot[0], tot[1], tot[2], late),
             'refused or other errors: %s' % (dict(L.err) or 'none'),
             'reads that did not give the last OK write: %d' % h.counts['M'],
             'latency at this site: p50 %(p50_ms)s ms, p99 %(p99_ms)s ms, p99.9 %(p999_ms)s ms, max %(max_ms)s ms' %
             S['latency']]
    for s, v in sorted(vis.items()):
        lines.append('visible at %s: p50 %s ms, p99 %s ms, max %s ms (%d writes, not seen %d, round trip %s ms)' % (
            s, v['p50_ms'], v['p99_ms'], v['max_ms'], v['n'], v['not_seen'], v['rtt_p50_ms']))
    lines += ['unknown deletes that did not get a new write: %d' % unsettled, 'history: %s' % path]
    lines += ['FAILURE %s' % x for x in L.failures]
    results.write_summary(rd, S, '\n'.join(lines))
    results.record(out, 'remote-load', rd, S['verdict'], start,
                   {k: S[k] for k in ('site', 'run_id', 'ok', 'refused', 'unknown', 'latency', 'visibility')})
    print('\n'.join(lines))
    return 3 if L.failures else 0
