# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""mmtorture: a load and check harness for a Valkey multi-master setup.

It sends mixed commands to all nodes at the same time, then checks that the nodes have the same data.
See README.md. It uses only the Python 3 standard library.
"""
import argparse
import array
import bisect
import collections
import json
import multiprocessing as mp
import multiprocessing.connection
import os
import queue
import random
import shutil
import re
import select
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
PORT_MIN, PORT_MAX = 7801, 7899
HOST = '127.0.0.1'
FAULTS_ON = False
WAIT_STEP = 5.0
NOT_READY = ('LOADING', 'BUSY', 'MASTERDOWN', 'TRYAGAIN')
TOKEN_MARK_S = 0.002
TOKEN_RE = re.compile(r'^([a-z]+)\.(\d+)\.(\d+);?$')
STALL_S = 2
KILL_LOSS_KINDS = ('missing elements', 'counter', 'hash field', 'zset member', 'stream length')


class RErr(str):
    """An error reply from the server."""


class Conn:
    """Minimal RESP2 client with pipelining."""

    def __init__(self, host, port, timeout=30.0, on_wait=None):
        self.s = socket.create_connection((host, port), timeout=5)
        self.s.settimeout(timeout)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        self.p = 0
        self.on_wait = on_wait

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass

    @staticmethod
    def enc(cmds):
        out = []
        for c in cmds:
            out.append(b'*%d\r\n' % len(c))
            for a in c:
                b = a if isinstance(a, bytes) else str(a).encode('latin-1')
                out.append(b'$%d\r\n%s\r\n' % (len(b), b))
        return b''.join(out)

    def send(self, cmds):
        self.s.sendall(self.enc(cmds))

    def _fill(self):
        """Read more bytes. With on_wait, wait in steps of WAIT_STEP seconds and call on_wait(seconds waited) after
        each step without data. on_wait can stop the wait with an exception."""
        if self.on_wait is not None:
            t0 = time.monotonic()
            while not select.select([self.s], [], [], WAIT_STEP)[0]:
                self.on_wait(time.monotonic() - t0)
        d = self.s.recv(262144)
        if not d:
            raise ConnectionError('connection closed by server')
        self.buf += d

    def _line(self):
        while True:
            i = self.buf.find(b'\r\n', self.p)
            if i >= 0:
                ln = bytes(self.buf[self.p:i])
                self.p = i + 2
                return ln
            self._fill()

    def _parse(self):
        ln = self._line()
        t = ln[:1]
        v = ln[1:]
        if t == b'+':
            return v.decode('latin-1')
        if t == b'-':
            return RErr(v.decode('latin-1'))
        if t == b':':
            return int(v)
        if t == b'$':
            n = int(v)
            if n < 0:
                return None
            while len(self.buf) - self.p < n + 2:
                self._fill()
            s = self.buf[self.p:self.p + n].decode('latin-1')
            self.p += n + 2
            return s
        if t == b'*':
            n = int(v)
            if n < 0:
                return None
            return [self._parse() for _ in range(n)]
        raise ConnectionError('bad RESP type %r' % t)

    def read(self):
        if self.p > 65536:
            del self.buf[:self.p]
            self.p = 0
        return self._parse()

    def cmd(self, *args):
        self.send([args])
        return self.read()

    def pipe(self, cmds):
        self.send(cmds)
        return [self.read() for _ in cmds]


def parse_info(text):
    d = {}
    for ln in text.splitlines():
        if ':' in ln and not ln.startswith('#'):
            k, v = ln.split(':', 1)
            d[k.strip()] = v.strip()
    return d


def now_str(t=None):
    return time.strftime('%H:%M:%S', time.localtime(t)) + ('.%03d' % (int((t or time.time()) * 1000) % 1000))


PROGRESS = os.environ.get('MMTORTURE_LOG')


def plog(msg):
    """Print one progress line, and append it to the file in MMTORTURE_LOG if it is set."""
    if PROGRESS:
        try:
            with open(PROGRESS, 'a') as f:
                f.write('%s mmtorture: %s\n' % (time.strftime('%Y-%m-%d %H:%M:%S'), msg))
        except OSError:
            pass
    print('[%s] %s' % (time.strftime('%H:%M:%S'), msg), flush=True)


EXPECTED_ERR = re.compile(
    r'^(WRONGTYPE|NOGROUP|BUSYGROUP|ERR no such key|ERR index out of range|ERR value is not an integer'
    r'|ERR value is not a valid float|ERR hash value is not|ERR increment or decrement would overflow'
    r'|ERR resulting score is not a number|ERR The XGROUP subcommand requires|ERR source and destination objects'
    r'|ERR string exceeds|ERR bit offset|ERR increment would produce NaN|ERR bit is not an integer'
    r'|ERR Number of keys can\'t be greater|BUSYKEY|ERR Function not found|ERR Library not found'
    r'|ERR The ID specified in XSETID|ERR The entries_added specified in XSETID|ERR could not decode requested zset member|ERR member \S+ does not exist'
    r'|ERR DB index is out of range)')
BAD_ERR = re.compile(r'\bMM\w*|(?i:replay|clock|multi-?master|connection closed)')
MM_REFUSALS = ('MMNOREPL swapdb', 'ERR The ID specified in XSETID is smaller than the last ID of the stream (multi-master)')


def err_prefix(msg):
    w = msg.split()
    if not w:
        return 'EMPTY'
    if w[0] == 'ERR':
        return ' '.join(w[:6])
    return w[0]


def classify(msg, family):
    """Classify an error reply as expected, fault or unexpected."""
    if BAD_ERR.search(msg) and not msg.startswith(MM_REFUSALS):
        return 'unexpected'
    if FAULTS_ON and msg.startswith(('LOADING', 'MASTERDOWN')):
        return 'fault'
    if FAULTS_ON and family == 'model' and msg.startswith('ERR Function not found'):
        return 'fault'
    if family == 'chaos' and (EXPECTED_ERR.match(msg) or msg.startswith(MM_REFUSALS)):
        return 'expected'
    return 'unexpected'


class Model:
    """The expected final state of the model keys. An op with a lost reply gives a range, not one value."""

    def __init__(self):
        self.num = {}
        self.sets = {}

    def ack(self, items):
        for it in items:
            if it[0] == 'n':
                e = self.num.setdefault((it[1], it[2]), [0, 0, 0])
                e[0] += it[3]
            else:
                self.sets.setdefault(it[1], [set(), set()])[0].add(it[2])

    def maybe(self, items):
        for it in items:
            if it[0] == 'n':
                e = self.num.setdefault((it[1], it[2]), [0, 0, 0])
                if it[3] > 0:
                    e[1] += it[3]
                else:
                    e[2] += it[3]
            else:
                self.sets.setdefault(it[1], [set(), set()])[1].add(it[2])

    def merge(self, o):
        for k, v in o.num.items():
            e = self.num.setdefault(k, [0, 0, 0])
            for i in range(3):
                e[i] += v[i]
        for k, v in o.sets.items():
            e = self.sets.setdefault(k, [set(), set()])
            e[0] |= v[0]
            e[1] |= v[1]


class Op:
    __slots__ = ('name', 'cmds', 'multi', 'family', 'items', 'cb', 'ri')

    def __init__(self, name, cmds, multi=False, family='chaos', items=None, cb=None, ri=0):
        self.name = name
        self.cmds = cmds
        self.multi = multi
        self.family = family
        self.items = items
        self.cb = cb
        self.ri = ri

    def ncmds(self):
        return len(self.cmds) + (2 if self.multi else 0)


class Seq:
    """Commands of one chaos op that go one after the other, not in MULTI. The callback gets the reply at index ri."""
    __slots__ = ('name', 'cmds', 'cb', 'ri')

    def __init__(self, name, cmds, cb=None, ri=0):
        self.name = name
        self.cmds = cmds
        self.cb = cb
        self.ri = ri


def op_name(x):
    if isinstance(x, Seq):
        return x.name
    return (x[0] if isinstance(x, tuple) else x)[0]


MODEL_FAMS = ['c', 'h', 's', 'l', 'z', 'x', 'p', 'a', 'f']
CTYPES = ['s', 'h', 'l', 'e', 'z', 'x', 'p', 'g', 'y']
NDB = 4
PATHS = ['/a', '/a/b', '/a/b/c', '/a/c', '/b', '/b/x', '/b/x/y', '/c']
LIB_M = ("#!lua name=mmtm\n"
         "redis.register_function('mmt_m', function(keys, args) redis.call('INCRBY', keys[1], args[1]) "
         "return redis.call('SADD', keys[2], args[2]) end)")
LIB_A = ("#!lua name=mmt\n"
         "redis.register_function('mmt_a', function(keys, args) redis.call('SET', keys[1], args[1]) "
         "return redis.call('RPUSH', keys[2], args[1]) end)\n"
         "redis.register_function('mmt_b', function(keys, args) redis.call('HSET', keys[1], args[1], args[2]) "
         "redis.call('ZINCRBY', keys[3], 1, args[1]) return redis.call('SADD', keys[2], args[1]) end)\n"
         "redis.register_function('mmt_c', function(keys, args) local v = redis.call('INCR', keys[1]) "
         "redis.call('SET', keys[2], v, 'PX', args[1]) return v end)")
LIB_A2 = LIB_A + "\n-- version 2"
LUA_A = "redis.call('SET',KEYS[1],ARGV[1]) return redis.call('RPUSH',KEYS[2],ARGV[1])"
LUA_B = "redis.call('HSET',KEYS[1],ARGV[1],ARGV[2]) return redis.call('SADD',KEYS[2],ARGV[1])"
LUA_C = "local v=redis.call('INCR',KEYS[1]) redis.call('SET',KEYS[2],v) return v"


class Gen:
    """Make random ops for one worker."""

    def __init__(self, cfg, node, wid, seed):
        self.r = random.Random(seed)
        self.cfg = cfg
        self.tag = '%s.%d' % (node, wid)
        self.n = 0
        self.nk = cfg['chaos_keys']
        self.nm = cfg['model_keys']
        self.ttl = cfg['chaos_ttl']
        self.ids = collections.defaultdict(lambda: collections.deque(maxlen=20))
        self.cons = 'cn%s' % self.tag
        wr = [
            (6, self.f_set), (2, self.f_getset), (2, self.f_getdel), (2, self.f_getex), (3, self.f_setrange),
            (3, self.f_append), (3, self.f_setbit), (3, self.f_bitfield), (2, self.f_mset), (1, self.f_msetnx),
            (2, self.f_incrbyfloat), (2, self.f_incr), (5, self.f_del), (2, self.f_unlink), (4, self.f_expire),
            (2, self.f_persist), (3, self.f_rename), (1, self.f_renamenx), (3, self.f_copy),
            (6, self.f_hset), (3, self.f_hdel), (2, self.f_hsetnx), (2, self.f_hincrbyfloat), (2, self.f_hincrby),
            (2, self.f_hgetdel),
            (4, self.f_lpush), (4, self.f_rpush), (3, self.f_lpop), (3, self.f_rpop), (2, self.f_lset),
            (2, self.f_linsert), (2, self.f_lrem), (2, self.f_ltrim), (2, self.f_lmove), (1, self.f_rpoplpush),
            (5, self.f_sadd), (3, self.f_srem), (2, self.f_smove), (2, self.f_spop), (1, self.f_sinterstore),
            (2, self.f_sunionstore),
            (6, self.f_zadd), (3, self.f_zrem), (2, self.f_zpopmin), (2, self.f_zpopmax), (2, self.f_zremrange),
            (2, self.f_zunionstore),
            (4, self.f_xadd), (2, self.f_xdel), (2, self.f_xtrim), (2, self.f_xgroup), (2, self.f_xreadgroup),
            (2, self.f_xack),
            (3, self.f_pfadd), (1, self.f_pfmerge), (3, self.f_geoadd), (2, self.f_sort),
            (2, self.f_hexpire), (1, self.f_hpexpire), (1, self.f_hexpireat), (1, self.f_hpexpireat),
            (1, self.f_hpersist), (2, self.f_hgetex), (2, self.f_hsetex), (1, self.f_hmset),
            (1, self.f_blpop), (1, self.f_brpop), (1, self.f_blmove), (1, self.f_blmpop), (1, self.f_brpoplpush),
            (1, self.f_bzpopmin), (1, self.f_bzpopmax), (1, self.f_bzmpop), (1, self.f_lmpop), (1, self.f_zmpop),
            (2, self.f_lpushx), (2, self.f_rpushx),
            (1, self.f_sdiffstore), (1, self.f_zdiffstore), (1, self.f_zinterstore), (1, self.f_zrangestore),
            (1, self.f_geosearchstore), (1, self.f_georadius), (1, self.f_georadiusbymember), (1, self.f_bitop),
            (1, self.f_zremrangebylex), (1, self.f_zremrangebyrank),
            (2, self.f_move), (1, self.f_copydb), (0.3, self.f_swapdb), (0.2, self.f_flushdb), (1, self.f_restore),
            (1, self.f_pexpireat),
            (1, self.f_setex), (1, self.f_psetex), (1, self.f_setnx), (1, self.f_msetex), (1, self.f_delex),
            (1, self.f_delifeq), (2, self.f_increx),
            (1, self.f_xclaim), (1, self.f_xautoclaim), (1, self.f_xsetid), (1, self.f_xackdel), (1, self.f_xdelex),
            (1, self.f_xgroup2),
            (3, self.f_phset), (1, self.f_phmset), (2, self.f_phdel), (1, self.f_phpathdel),
            (3, self.f_fcall), (0.3, self.f_function),
        ]
        self.dumps = collections.deque(maxlen=30)
        self.only = set(x.upper() for x in cfg['only'].split(',') if x) if cfg.get('only') else None
        self.db0 = cfg['model_ratio'] == 0 and self.only is not None
        if self.only is not None and 'FLUSHALL' in self.only:
            wr.append((0.2, self.f_flushall))
        if self.only is not None:
            keep = []
            for w, f in wr:
                if {op_name(f()) for _ in range(40)} & self.only:
                    keep.append((w, f))
            wr = keep
        self.writes = wr
        self.w_fn = [f for _, f in wr]
        self.w_w = [w for w, _ in wr]
        self.reads_on = self.only is None
        self.multi_on = self.only is None or 'MULTI' in self.only
        self.eval_on = self.only is None or 'EVAL' in self.only
        rd = [self.r_get, self.r_hgetall, self.r_lrange, self.r_zrange, self.r_xrange, self.r_scan, self.r_smembers,
              self.r_misc, self.r_mget, self.r_phgetall] + ([self.r_pfcount] if cfg['hll_reads'] else [])
        self.rd = rd

    def K(self, t):
        if t != 'p' and self.r.random() < 0.04:
            t = self.r.choice(CTYPES[:6] + ['g'])
        return 'c:%s:%d' % (t, self.r.randrange(self.nk))

    def val(self):
        r = self.r.random()
        if r < 0.6:
            return 'v%d' % self.r.randrange(40)
        if r < 0.8:
            return str(self.r.randrange(-50, 500))
        if r < 0.9:
            return '%.2f' % self.r.uniform(-50, 50)
        return 'x' * self.r.randrange(1, 200)

    def tok(self):
        self.n += 1
        return '%s.%d' % (self.tag, self.n)

    def f_set(self):
        r = self.r
        a = ['SET', self.K('s'), self.val()]
        o = r.random()
        if o < 0.25:
            a += ['EX', r.randint(1, self.ttl)]
        elif o < 0.4:
            a += ['PX', r.randint(200, self.ttl * 1000)]
        elif o < 0.5:
            a.append('KEEPTTL')
        c = r.random()
        if c < 0.15:
            a.append('NX')
        elif c < 0.3:
            a.append('XX')
        if r.random() < 0.2:
            a.append('GET')
        return a

    def f_getset(self):
        return ['GETSET', self.K('s'), self.val()]

    def f_getdel(self):
        return ['GETDEL', self.K('s')]

    def f_getex(self):
        o = self.r.random()
        k = self.K('s')
        if o < 0.4:
            return ['GETEX', k, 'EX', self.r.randint(1, self.ttl)]
        if o < 0.7:
            return ['GETEX', k, 'PX', self.r.randint(200, self.ttl * 1000)]
        return ['GETEX', k, 'PERSIST']

    def f_setrange(self):
        return ['SETRANGE', self.K('s'), self.r.randrange(0, 50), self.val()]

    def f_append(self):
        return ['APPEND', self.K('s'), self.val()]

    def f_setbit(self):
        return ['SETBIT', self.K('s'), self.r.randrange(0, 1000), self.r.randrange(2)]

    def f_bitfield(self):
        r = self.r.random()
        k = self.K('s')
        if r < 0.4:
            return ['BITFIELD', k, 'INCRBY', 'u8', self.r.randrange(0, 4) * 8, self.r.randint(1, 5)]
        if r < 0.8:
            return ['BITFIELD', k, 'SET', 'u8', '#%d' % self.r.randrange(0, 4), self.r.randrange(256)]
        return ['BITFIELD', k, 'GET', 'u8', 0]

    def f_mset(self):
        a = ['MSET']
        for _ in range(self.r.randint(1, 3)):
            a += [self.K('s'), self.val()]
        return a

    def f_msetnx(self):
        a = ['MSETNX']
        for _ in range(self.r.randint(1, 3)):
            a += [self.K('s'), self.val()]
        return a

    def f_incrbyfloat(self):
        return ['INCRBYFLOAT', self.K('s'), '%.3f' % self.r.uniform(-10, 10)]

    def f_incr(self):
        return [self.r.choice(['INCR', 'DECR']), self.K('s')]

    def pair(self):
        t = self.r.choice(CTYPES)
        if t == 'p':
            return self.K('p'), self.K('p')
        return self.K(t), self.K(self.r.choice(CTYPES[:6] + ['g']) if self.r.random() < 0.1 else t)

    def f_del(self):
        return ['DEL'] + [self.K(self.r.choice(CTYPES)) for _ in range(self.r.randint(1, 3))]

    def f_unlink(self):
        return ['UNLINK'] + [self.K(self.r.choice(CTYPES)) for _ in range(self.r.randint(1, 2))]

    def f_expire(self):
        k = self.K(self.r.choice(CTYPES))
        o = self.r.random()
        if o < 0.35:
            return ['EXPIRE', k, self.r.randint(1, self.ttl)]
        if o < 0.7:
            return ['PEXPIRE', k, self.r.randint(100, self.ttl * 1000)]
        return ['EXPIREAT', k, int(time.time()) + self.r.randint(-1, self.ttl)]

    def f_persist(self):
        return ['PERSIST', self.K(self.r.choice(CTYPES))]

    def f_rename(self):
        return ['RENAME', *self.pair()]

    def f_renamenx(self):
        return ['RENAMENX', *self.pair()]

    def f_copy(self):
        a = ['COPY', *self.pair()]
        if self.r.random() < 0.5:
            a.append('REPLACE')
        return a

    def f_hset(self):
        a = ['HSET', self.K('h')]
        for _ in range(self.r.randint(1, 3)):
            a += ['f%d' % self.r.randrange(16), self.val()]
        return a

    def f_hdel(self):
        return ['HDEL', self.K('h')] + ['f%d' % self.r.randrange(16) for _ in range(self.r.randint(1, 3))]

    def f_hsetnx(self):
        return ['HSETNX', self.K('h'), 'f%d' % self.r.randrange(16), self.val()]

    def f_hincrbyfloat(self):
        return ['HINCRBYFLOAT', self.K('h'), 'g%d' % self.r.randrange(4), '%.2f' % self.r.uniform(-5, 5)]

    def f_hincrby(self):
        return ['HINCRBY', self.K('h'), 'i%d' % self.r.randrange(4), self.r.randint(-5, 5)]

    def f_hgetdel(self):
        n = self.r.randint(1, 3)
        return ['HGETDEL', self.K('h'), 'FIELDS', n] + ['f%d' % self.r.randrange(16) for _ in range(n)]

    def f_lpush(self):
        return ['LPUSH', self.K('l')] + [self.val() for _ in range(self.r.randint(1, 3))]

    def f_rpush(self):
        return ['RPUSH', self.K('l')] + [self.val() for _ in range(self.r.randint(1, 3))]

    def f_lpop(self):
        a = ['LPOP', self.K('l')]
        if self.r.random() < 0.3:
            a.append(self.r.randint(1, 3))
        return a

    def f_rpop(self):
        a = ['RPOP', self.K('l')]
        if self.r.random() < 0.3:
            a.append(self.r.randint(1, 3))
        return a

    def f_lset(self):
        return ['LSET', self.K('l'), self.r.randint(-3, 6), self.val()]

    def f_linsert(self):
        return ['LINSERT', self.K('l'), self.r.choice(['BEFORE', 'AFTER']), 'v%d' % self.r.randrange(40), self.val()]

    def f_lrem(self):
        return ['LREM', self.K('l'), self.r.randint(-2, 2), 'v%d' % self.r.randrange(40)]

    def f_ltrim(self):
        return ['LTRIM', self.K('l'), self.r.randint(0, 3), self.r.randint(3, 30)]

    def f_lmove(self):
        return ['LMOVE', self.K('l'), self.K('l'), self.r.choice(['LEFT', 'RIGHT']), self.r.choice(['LEFT', 'RIGHT'])]

    def f_rpoplpush(self):
        return ['RPOPLPUSH', self.K('l'), self.K('l')]

    def mem(self):
        return 'm%d' % self.r.randrange(40)

    def f_sadd(self):
        return ['SADD', self.K('e')] + [self.mem() for _ in range(self.r.randint(1, 3))]

    def f_srem(self):
        return ['SREM', self.K('e')] + [self.mem() for _ in range(self.r.randint(1, 3))]

    def f_smove(self):
        return ['SMOVE', self.K('e'), self.K('e'), self.mem()]

    def f_spop(self):
        a = ['SPOP', self.K('e')]
        if self.r.random() < 0.3:
            a.append(self.r.randint(1, 3))
        return a

    def f_sinterstore(self):
        return ['SINTERSTORE', self.K('e'), self.K('e'), self.K('e')]

    def f_sunionstore(self):
        return ['SUNIONSTORE', self.K('e'), self.K('e'), self.K('e')]

    def sc(self):
        if self.r.random() < 0.7:
            return self.r.randint(-10, 10)
        return '%.2f' % self.r.uniform(-10, 10)

    def f_zadd(self):
        r = self.r
        a = ['ZADD', self.K('z')]
        o = r.random()
        if o < 0.15:
            a.append('NX')
        elif o < 0.3:
            a.append('XX')
        elif o < 0.45:
            a.append('GT')
        elif o < 0.6:
            a.append('LT')
        if r.random() < 0.3:
            a.append('CH')
        if r.random() < 0.15:
            a.append('INCR')
            a += [self.sc(), self.mem()]
        else:
            for _ in range(r.randint(1, 3)):
                a += [self.sc(), self.mem()]
        return a

    def f_zrem(self):
        return ['ZREM', self.K('z')] + [self.mem() for _ in range(self.r.randint(1, 3))]

    def f_zpopmin(self):
        return ['ZPOPMIN', self.K('z'), self.r.randint(1, 2)]

    def f_zpopmax(self):
        return ['ZPOPMAX', self.K('z'), self.r.randint(1, 2)]

    def f_zremrange(self):
        a = self.r.randint(-10, 5)
        return ['ZREMRANGEBYSCORE', self.K('z'), a, a + self.r.randint(0, 6)]

    def f_zunionstore(self):
        return ['ZUNIONSTORE', self.K('z'), 2, self.K('z'), self.K('z')]

    def f_xadd(self):
        r = self.r
        k = self.K('x')
        a = ['XADD', k]
        if r.random() < 0.3:
            a += ['MAXLEN', r.choice(['~', '=']), r.randint(5, 50)]
        a += ['*', 'f', self.val()]

        def cb(rep, k=k):
            if isinstance(rep, str) and not isinstance(rep, RErr):
                self.ids[k].append(rep)
        return a, cb

    def f_xdel(self):
        k = self.K('x')
        d = self.ids.get(k)
        i = self.r.choice(list(d)) if d else '1-1'
        return ['XDEL', k, i]

    def f_xtrim(self):
        k = self.K('x')
        if self.r.random() < 0.6:
            return ['XTRIM', k, 'MAXLEN', self.r.randint(0, 30)]
        return ['XTRIM', k, 'MINID', '%d-0' % (int(time.time() * 1000) - self.r.randint(0, 20000))]

    def f_xgroup(self):
        return ['XGROUP', 'CREATE', self.K('x'), 'g%d' % self.r.randrange(2), self.r.choice(['$', '0']),
                'MKSTREAM'] if self.r.random() < 0.8 else ['XGROUP', 'DESTROY', self.K('x'), 'g%d' % self.r.randrange(2)]

    def f_xreadgroup(self):
        k = self.K('x')
        a = ['XREADGROUP', 'GROUP', 'g%d' % self.r.randrange(2), self.cons, 'COUNT', self.r.randint(1, 5),
             'STREAMS', k, '>']

        def cb(rep, k=k):
            try:
                for _, ents in rep or []:
                    for e in ents:
                        self.ids[k].append(e[0])
            except (TypeError, ValueError, IndexError):
                pass
        return a, cb

    def f_xack(self):
        k = self.K('x')
        d = self.ids.get(k)
        i = self.r.choice(list(d)) if d else '1-1'
        return ['XACK', k, 'g%d' % self.r.randrange(2), i]

    def f_pfadd(self):
        return ['PFADD', self.K('p')] + ['e%d' % self.r.randrange(500) for _ in range(self.r.randint(1, 4))]

    def f_pfmerge(self):
        return ['PFMERGE', self.K('p'), self.K('p'), self.K('p')]

    def f_geoadd(self):
        return ['GEOADD', self.K('g'), '%.4f' % self.r.uniform(-120, 120), '%.4f' % self.r.uniform(-80, 80), self.mem()]

    def f_sort(self):
        src = self.K(self.r.choice(['l', 'e', 'z']))
        return ['SORT', src, 'ALPHA', 'LIMIT', 0, 10, 'STORE', self.K('l')]

    def fields(self, lo=1, hi=3):
        n = self.r.randint(lo, hi)
        return ['FIELDS', n] + ['f%d' % self.r.randrange(16) for _ in range(n)]

    def hexp_cond(self):
        o = self.r.random()
        if o < 0.6:
            return []
        return [self.r.choice(['NX', 'XX', 'GT', 'LT'])]

    def f_hexpire(self):
        return ['HEXPIRE', self.K('h'), self.r.randint(1, self.ttl)] + self.hexp_cond() + self.fields()

    def f_hpexpire(self):
        return ['HPEXPIRE', self.K('h'), self.r.randint(100, self.ttl * 1000)] + self.hexp_cond() + self.fields()

    def f_hexpireat(self):
        return ['HEXPIREAT', self.K('h'), int(time.time()) + self.r.randint(-1, self.ttl)] + self.hexp_cond() + \
            self.fields()

    def f_hpexpireat(self):
        return ['HPEXPIREAT', self.K('h'), int(time.time() * 1000) + self.r.randint(-500, self.ttl * 1000)] + \
            self.hexp_cond() + self.fields()

    def f_hpersist(self):
        return ['HPERSIST', self.K('h')] + self.fields()

    def ttl_opt(self, keep=None):
        r = self.r
        o = r.random()
        if o < 0.25:
            return ['EX', r.randint(1, self.ttl)]
        if o < 0.45:
            return ['PX', r.randint(200, self.ttl * 1000)]
        if o < 0.55:
            return ['EXAT', int(time.time()) + r.randint(1, self.ttl)]
        if o < 0.65:
            return ['PXAT', int(time.time() * 1000) + r.randint(200, self.ttl * 1000)]
        if o < 0.8 and keep:
            return [keep]
        return []

    def f_hgetex(self):
        return ['HGETEX', self.K('h')] + self.ttl_opt('PERSIST') + self.fields()

    def f_hsetex(self):
        r = self.r
        a = ['HSETEX', self.K('h')]
        o = r.random()
        if o < 0.15:
            a.append(r.choice(['NX', 'XX']))
        o = r.random()
        if o < 0.3:
            a.append(r.choice(['FNX', 'FXX']))
        a += self.ttl_opt('KEEPTTL')
        n = r.randint(1, 3)
        a += ['FIELDS', n]
        for _ in range(n):
            a += ['f%d' % r.randrange(16), self.val()]
        return a

    def f_hmset(self):
        a = ['HMSET', self.K('h')]
        for _ in range(self.r.randint(1, 3)):
            a += ['f%d' % self.r.randrange(16), self.val()]
        return a

    def tmo(self):
        return self.r.choice(['0.01', '0.02', '0.005'])

    def f_blpop(self):
        return ['BLPOP'] + [self.K('l') for _ in range(self.r.randint(1, 2))] + [self.tmo()]

    def f_brpop(self):
        return ['BRPOP'] + [self.K('l') for _ in range(self.r.randint(1, 2))] + [self.tmo()]

    def f_blmove(self):
        return ['BLMOVE', self.K('l'), self.K('l'), self.r.choice(['LEFT', 'RIGHT']), self.r.choice(['LEFT', 'RIGHT']),
                self.tmo()]

    def f_brpoplpush(self):
        return ['BRPOPLPUSH', self.K('l'), self.K('l'), self.tmo()]

    def mpop(self, name, t, ends, tmo=False):
        n = self.r.randint(1, 3)
        a = [name] + ([self.tmo()] if tmo else []) + [n] + [self.K(t) for _ in range(n)] + [self.r.choice(ends)]
        if self.r.random() < 0.5:
            a += ['COUNT', self.r.randint(1, 3)]
        return a

    def f_blmpop(self):
        return self.mpop('BLMPOP', 'l', ['LEFT', 'RIGHT'], True)

    def f_lmpop(self):
        return self.mpop('LMPOP', 'l', ['LEFT', 'RIGHT'])

    def f_bzmpop(self):
        return self.mpop('BZMPOP', 'z', ['MIN', 'MAX'], True)

    def f_zmpop(self):
        return self.mpop('ZMPOP', 'z', ['MIN', 'MAX'])

    def f_bzpopmin(self):
        return ['BZPOPMIN'] + [self.K('z') for _ in range(self.r.randint(1, 2))] + [self.tmo()]

    def f_bzpopmax(self):
        return ['BZPOPMAX'] + [self.K('z') for _ in range(self.r.randint(1, 2))] + [self.tmo()]

    def f_lpushx(self):
        return ['LPUSHX', self.K('l')] + [self.val() for _ in range(self.r.randint(1, 3))]

    def f_rpushx(self):
        return ['RPUSHX', self.K('l')] + [self.val() for _ in range(self.r.randint(1, 3))]

    def f_sdiffstore(self):
        return ['SDIFFSTORE', self.K('e'), self.K('e'), self.K('e')]

    def zsrc(self):
        n = self.r.randint(1, 3)
        return [n] + [self.K('z') for _ in range(n)]

    def f_zdiffstore(self):
        return ['ZDIFFSTORE', self.K('z')] + self.zsrc()

    def f_zinterstore(self):
        a = ['ZINTERSTORE', self.K('z')] + self.zsrc()
        if self.r.random() < 0.3:
            a += ['WEIGHTS'] + [self.r.randint(1, 3) for _ in range(a[2])]
        if self.r.random() < 0.3:
            a += ['AGGREGATE', self.r.choice(['SUM', 'MIN', 'MAX'])]
        return a

    def f_zrangestore(self):
        r = self.r
        a = ['ZRANGESTORE', self.K('z'), self.K('z')]
        o = r.random()
        if o < 0.4:
            a += [r.randint(0, 3), r.randint(3, 20)]
        elif o < 0.7:
            lo = r.randint(-10, 5)
            a += [lo, lo + r.randint(0, 8), 'BYSCORE']
        else:
            lo = r.randrange(40)
            a += ['[m%d' % lo, '(m%d' % (lo + r.randint(1, 20)), 'BYLEX']
        if r.random() < 0.2 and o >= 0.4:
            a = a[:3] + [a[4], a[3]] + a[5:] + ['REV']
        if r.random() < 0.2 and o >= 0.4:
            a += ['LIMIT', 0, r.randint(1, 5)]
        return a

    def unit_r(self):
        return [self.r.choice([1000, 3000, 6000]), 'km']

    def f_geosearchstore(self):
        r = self.r
        a = ['GEOSEARCHSTORE', self.K('g'), self.K('g')]
        if r.random() < 0.5:
            a += ['FROMMEMBER', self.mem()]
        else:
            a += ['FROMLONLAT', '%.3f' % r.uniform(-120, 120), '%.3f' % r.uniform(-80, 80)]
        if r.random() < 0.5:
            a += ['BYRADIUS'] + self.unit_r()
        else:
            a += ['BYBOX', r.choice([2000, 8000]), r.choice([2000, 8000]), 'km']
        if r.random() < 0.3:
            a += ['COUNT', r.randint(1, 5)]
        if r.random() < 0.5:
            a.append('STOREDIST')
        return a

    def f_georadius(self):
        a = ['GEORADIUS', self.K('g'), '%.3f' % self.r.uniform(-120, 120), '%.3f' % self.r.uniform(-80, 80)] + \
            self.unit_r()
        return a + [self.r.choice(['STORE', 'STOREDIST']), self.K(self.r.choice(['g', 'z']))]

    def f_georadiusbymember(self):
        a = ['GEORADIUSBYMEMBER', self.K('g'), self.mem()] + self.unit_r()
        if self.r.random() < 0.3:
            a += ['COUNT', self.r.randint(1, 5)]
        return a + [self.r.choice(['STORE', 'STOREDIST']), self.K(self.r.choice(['g', 'z']))]

    def f_bitop(self):
        op = self.r.choice(['AND', 'OR', 'XOR', 'NOT'])
        n = 1 if op == 'NOT' else self.r.randint(2, 3)
        return ['BITOP', op, self.K('s')] + [self.K('s') for _ in range(n)]

    def f_zremrangebylex(self):
        lo = self.r.randrange(40)
        a = self.r.choice(['[', '('])
        return ['ZREMRANGEBYLEX', self.K('z'), self.r.choice(['-', '%sm%d' % (a, lo)]),
                '%sm%d' % (self.r.choice(['[', '(']), lo + self.r.randint(0, 6))]

    def f_zremrangebyrank(self):
        a = self.r.randint(-4, 3)
        return ['ZREMRANGEBYRANK', self.K('z'), a, a + self.r.randint(0, 3)]

    def odb(self, lo=1):
        return self.r.randint(lo, NDB - 1)

    def f_move(self):
        k = self.K(self.r.choice(CTYPES))
        if self.r.random() < 0.5:
            return ['MOVE', k, self.odb()]
        d = self.odb()
        return Seq('MOVE', [['SELECT', d], ['MOVE', k, self.r.choice([0, 0, self.odb()])], ['SELECT', 0]], ri=1)

    def f_copydb(self):
        a = ['COPY', *self.pair(), 'DB', self.odb()]
        if self.r.random() < 0.5:
            a.append('REPLACE')
        return a

    def f_swapdb(self):
        a, b = self.r.sample(range(0 if self.db0 else 1, NDB), 2)
        return ['SWAPDB', a, b]

    def f_flushdb(self):
        d = self.odb(0 if self.db0 else 1)
        o = [] if self.r.random() < 0.5 else [self.r.choice(['ASYNC', 'SYNC'])]
        if d == 0:
            return ['FLUSHDB'] + o
        return Seq('FLUSHDB', [['SELECT', d], ['FLUSHDB'] + o, ['SELECT', 0]], ri=1)

    def f_flushall(self):
        return ['FLUSHALL'] + ([] if self.r.random() < 0.5 else [self.r.choice(['ASYNC', 'SYNC'])])

    def f_restore(self):
        r = self.r
        t = r.choice(CTYPES)
        src = self.K(t)

        def cb(rep, t=t):
            if isinstance(rep, str) and not isinstance(rep, RErr):
                self.dumps.append((t, rep))
        cmds = []
        if self.dumps:
            dt, pl = r.choice(list(self.dumps))
            o = r.random()
            if o < 0.5:
                ttl = [0]
            elif o < 0.8:
                ttl = [r.randint(200, self.ttl * 1000)]
            else:
                ttl = [int(time.time() * 1000) + r.randint(-500, self.ttl * 1000), 'ABSTTL']
            a = ['RESTORE', self.K(dt), ttl[0], pl]
            if r.random() < 0.6:
                a.append('REPLACE')
            a += ttl[1:]
            if r.random() < 0.2:
                a += r.choice([['IDLETIME', r.randint(0, 100)], ['FREQ', r.randint(0, 255)]])
            cmds.append(a)
        cmds.append(['DUMP', src])
        return Seq('RESTORE', cmds, cb=cb, ri=len(cmds) - 1)

    def f_pexpireat(self):
        return ['PEXPIREAT', self.K(self.r.choice(CTYPES)), int(time.time() * 1000) + self.r.randint(-500, self.ttl * 1000)]

    def f_setex(self):
        return ['SETEX', self.K('s'), self.r.randint(1, self.ttl), self.val()]

    def f_psetex(self):
        return ['PSETEX', self.K('s'), self.r.randint(200, self.ttl * 1000), self.val()]

    def f_setnx(self):
        return ['SETNX', self.K('s'), self.val()]

    def f_msetex(self):
        n = self.r.randint(1, 3)
        a = ['MSETEX', n]
        for _ in range(n):
            a += [self.K('s'), self.val()]
        if self.r.random() < 0.3:
            a.append(self.r.choice(['NX', 'XX']))
        return a + self.ttl_opt('KEEPTTL')

    def f_delex(self):
        return ['DELEX', self.K('s'), self.r.choice(['IFEQ', 'IFNE']), 'v%d' % self.r.randrange(40)]

    def f_delifeq(self):
        return ['DELIFEQ', self.K('s'), 'v%d' % self.r.randrange(40)]

    def f_increx(self):
        r = self.r
        a = ['INCREX', self.K('s')]
        if r.random() < 0.2:
            a.append(r.choice(['NX', 'XX']))
        t = self.ttl_opt('PERSIST')
        a += t
        if r.random() < 0.3 and t and t[0] != 'PERSIST':
            a.append('ENX')
        if r.random() < 0.7:
            a += ['BYINT', r.randint(-5, 9)]
        elif r.random() < 0.5:
            a += ['BYFLOAT', '%.2f' % r.uniform(-5, 5)]
        if r.random() < 0.3:
            a += ['LBOUND', r.randint(-50, 0)]
        if r.random() < 0.3:
            a += ['UBOUND', r.randint(0, 80)]
        if r.random() < 0.3:
            a.append('SATURATE')
        return a

    def xid(self, k):
        d = self.ids.get(k)
        return self.r.choice(list(d)) if d else '1-1'

    def f_xclaim(self):
        r = self.r
        k = self.K('x')
        a = ['XCLAIM', k, 'g%d' % r.randrange(2), self.cons, r.choice([0, 0, 10, 1000])] + \
            [self.xid(k) for _ in range(r.randint(1, 3))]
        for o in (['IDLE', r.randint(0, 500)], ['RETRYCOUNT', r.randint(0, 5)], ['FORCE'], ['JUSTID']):
            if r.random() < 0.2:
                a += o
        return a

    def f_xautoclaim(self):
        r = self.r
        a = ['XAUTOCLAIM', self.K('x'), 'g%d' % r.randrange(2), self.cons, r.choice([0, 10]), '0-0',
             'COUNT', r.randint(1, 10)]
        if r.random() < 0.3:
            a.append('JUSTID')
        return a

    def f_xsetid(self):
        r = self.r
        k = self.K('x')
        d = self.ids.get(k)
        if d and r.random() < 0.5:
            ms, sq = max(d, key=lambda x: tuple(int(p) for p in x.split('-'))).split('-')
            i = '%s-%d' % (ms, int(sq) + r.randint(0, 3))
        else:
            i = '%d-%d' % (int(time.time() * 1000) + r.randint(-3000, 300), r.randint(0, 5))
        a = ['XSETID', k, i]
        if r.random() < 0.15:
            a += ['ENTRIESADDED', r.randint(1000, 100000)]
        return a

    def xids(self, k):
        n = self.r.randint(1, 3)
        return ['IDS', n] + [self.xid(k) for _ in range(n)]

    def f_xackdel(self):
        k = self.K('x')
        a = ['XACKDEL', k, 'g%d' % self.r.randrange(2)]
        if self.r.random() < 0.6:
            a.append(self.r.choice(['KEEPREF', 'DELREF', 'ACKED']))
        return a + self.xids(k)

    def f_xdelex(self):
        k = self.K('x')
        a = ['XDELEX', k]
        if self.r.random() < 0.6:
            a.append(self.r.choice(['KEEPREF', 'DELREF', 'ACKED']))
        return a + self.xids(k)

    def f_xgroup2(self):
        r = self.r
        k = self.K('x')
        g = 'g%d' % r.randrange(2)
        o = r.random()
        if o < 0.4:
            return ['XGROUP', 'SETID', k, g, r.choice(['$', '0', self.xid(k)])]
        if o < 0.7:
            return ['XGROUP', 'CREATECONSUMER', k, g, 'cx%d' % r.randrange(4)]
        return ['XGROUP', 'DELCONSUMER', k, g, r.choice(['cx%d' % r.randrange(4), self.cons])]

    def path(self):
        return self.r.choice(PATHS)

    def phfields(self):
        n = self.r.randint(1, 3)
        a = ['FIELDS', n]
        for _ in range(n):
            a += ['f%d' % self.r.randrange(6), self.val()]
        return a

    def f_phset(self):
        a = ['PHSET', self.K('y'), self.path()]
        if self.r.random() < 0.25:
            a.append(self.r.choice(['FNX', 'FXX']))
        return a + self.phfields()

    def f_phmset(self):
        a = ['PHMSET', self.K('y')]
        for p in self.r.sample(PATHS, self.r.randint(1, 3)):
            a += [p] + self.phfields()
        return a

    def f_phdel(self):
        return ['PHDEL', self.K('y'), self.path()] + ['f%d' % self.r.randrange(6) for _ in range(self.r.randint(0, 2))]

    def f_phpathdel(self):
        if self.r.random() < 0.05:
            return ['PHPATHDEL', self.K('y'), '', 'WITHSUBPATHS']
        a = ['PHPATHDEL', self.K('y'), self.path()]
        if self.r.random() < 0.4:
            a.append('WITHSUBPATHS')
        return a

    def f_fcall(self):
        o = self.r.random()
        if o < 0.4:
            return ['FCALL', 'mmt_a', 2, self.K('s'), self.K('l'), self.val()]
        if o < 0.7:
            return ['FCALL', 'mmt_b', 3, self.K('h'), self.K('e'), self.K('z'), 'f%d' % self.r.randrange(16), self.val()]
        return ['FCALL', 'mmt_c', 2, self.K('s'), self.K('s'), self.r.randint(200, self.ttl * 1000)]

    def f_function(self):
        o = self.r.random()
        if o < 0.5:
            return ['FUNCTION', 'LOAD', 'REPLACE', self.r.choice([LIB_A, LIB_A2])]
        if o < 0.7 and self.cfg.get('fdump'):
            return ['FUNCTION', 'RESTORE', self.cfg['fdump'], 'REPLACE']
        if o < 0.9 or not self.db0:
            return ['FUNCTION', 'DELETE', 'mmt']
        return ['FUNCTION', 'FLUSH'] + ([] if self.r.random() < 0.5 else [self.r.choice(['ASYNC', 'SYNC'])])

    def r_phgetall(self):
        return ['PHGETALL', self.K('y'), self.path()]

    def r_get(self):
        return ['GET', self.K('s')]

    def r_hgetall(self):
        return ['HGETALL', self.K('h')]

    def r_lrange(self):
        return ['LRANGE', self.K('l'), 0, self.r.randint(5, 40)]

    def r_zrange(self):
        return ['ZRANGE', self.K('z'), 0, self.r.randint(5, 40), 'WITHSCORES']

    def r_xrange(self):
        return ['XRANGE', self.K('x'), '-', '+', 'COUNT', 20]

    def r_scan(self):
        return ['SCAN', self.r.randrange(0, 300), 'COUNT', 50]

    def r_smembers(self):
        return ['SMEMBERS', self.K('e')]

    def r_pfcount(self):
        return ['PFCOUNT', self.K('p')]

    def r_misc(self):
        return [self.r.choice(['TTL', 'PTTL', 'EXISTS', 'TYPE', 'STRLEN', 'LLEN', 'SCARD', 'ZCARD', 'HLEN']),
                self.K(self.r.choice(CTYPES))]

    def r_mget(self):
        return ['MGET', self.K('s'), self.K('s'), 'm:c:%d' % self.r.randrange(self.nm)]

    def f_eval(self):
        o = self.r.random()
        if o < 0.4:
            return ['EVAL', LUA_A, 2, self.K('s'), self.K('l'), self.val()]
        if o < 0.7:
            return ['EVAL', LUA_B, 2, self.K('h'), self.K('e'), 'f%d' % self.r.randrange(16), self.val()]
        return ['EVAL', LUA_C, 2, self.K('s'), self.K('s')]

    def chaos_write(self):
        for _ in range(100):
            x = self.r.choices(self.w_fn, self.w_w)[0]()
            if self.only is None or op_name(x) in self.only:
                break
        return x

    def simple_write(self):
        for _ in range(50):
            x = self.chaos_write()
            if isinstance(x, Seq):
                continue
            a = x[0] if isinstance(x, tuple) else x
            if a[0] not in ('XREADGROUP',):
                return a
        return ['PING']

    def chaos_op(self):
        r = self.r.random()
        if r < 0.20 and self.reads_on:
            a = self.r.choice(self.rd)()
            return Op(a[0], [a])
        if r < 0.28 and self.multi_on and self.w_fn:
            n = self.r.randint(2, 5)
            return Op('MULTI', [self.simple_write() for _ in range(n)], multi=True)
        if r < 0.34 and self.eval_on:
            return Op('EVAL', [self.f_eval()])
        if not self.w_fn:
            return Op('PING', [['PING']])
        x = self.chaos_write()
        if isinstance(x, Seq):
            return Op(x.name, x.cmds, cb=x.cb, ri=x.ri)
        a, cb = x if isinstance(x, tuple) else (x, None)
        return Op(a[0], [a], cb=cb)

    def m_key(self, f):
        return 'm:%s:%d' % (f, self.r.randrange(self.nm))

    def model_op(self):
        r = self.r
        f = r.choice(MODEL_FAMS)
        k = self.m_key(f)
        if f == 'c':
            d = r.choice([-5, -4, -3, -2, -1, 1, 2, 3, 4, 5, 6, 7, 8, 9])
            o = r.random()
            if o < 0.4:
                a, d = ['INCRBY', k, d], d
            elif o < 0.6:
                a, d = ['DECRBY', k, d], -d
            elif o < 0.7:
                a = ['INCREX', k, 'BYINT', d]
            elif o < 0.85:
                a, d = ['INCR', k], 1
            else:
                a, d = ['DECR', k], -1
            return Op(a[0], [a], family='model', items=[('n', k, '', d)])
        if f == 'h':
            d = r.choice([-3, -2, -1, 1, 2, 3, 4])
            fl = 'f%d' % r.randrange(12)
            return Op('HINCRBY', [['HINCRBY', k, fl, d]], family='model', items=[('n', k, fl, d)])
        if f == 's':
            ms = [('s%d' % r.randrange(400)) if r.random() < 0.7 else self.tok() for _ in range(r.randint(1, 3))]
            return Op('SADD', [['SADD', k] + ms], family='model', items=[('s', k, m) for m in ms])
        if f == 'l':
            ts = [self.tok() for _ in range(r.randint(1, 3))]
            return Op('RPUSH', [['RPUSH', k] + ts], family='model', items=[('s', k, t) for t in ts])
        if f == 'z':
            d = r.choice([-3, -2, -1, 1, 2, 3, 4, 5])
            m = 'z%d' % r.randrange(30)
            if r.random() < 0.3:
                return Op('ZADD', [['ZADD', k, 'INCR', d, m]], family='model', items=[('n', k, m, d)])
            return Op('ZINCRBY', [['ZINCRBY', k, d, m]], family='model', items=[('n', k, m, d)])
        if f == 'f':
            n = r.randrange(self.nm)
            d = r.choice([-2, -1, 1, 2, 3])
            t = self.tok()
            ck, sk = 'm:c:%d' % n, 'm:s:%d' % n
            return Op('FCALL', [['FCALL', 'mmt_m', 2, ck, sk, d, t]], family='model',
                      items=[('n', ck, '', d), ('s', sk, t)])
        if f == 'x':
            t = self.tok()
            return Op('XADD', [['XADD', k, '*', 't', t]], family='model', items=[('n', k, '#', 1), ('s', k, t)])
        if f == 'p':
            ts = [self.tok() for _ in range(r.randint(1, 3))]
            return Op('PFADD', [['PFADD', k] + ts], family='model', items=[('s', k, t) for t in ts])
        t = self.tok() + ';'
        return Op('APPEND', [['APPEND', k, t]], family='model', items=[('s', k, t)])

    def op(self):
        if self.r.random() < self.cfg['model_ratio']:
            return self.model_op()
        return self.chaos_op()


class WStats:
    """The counters of one worker."""

    def __init__(self):
        self.calls = collections.Counter()
        self.errs = {}
        self.lat = array.array('f')
        self.slow = []
        self.conn_errors = 0
        self.conn_err_msgs = collections.Counter()
        self.maybe_ops = 0
        self.acked_ops = 0

    def err(self, name, cls, msg):
        k = (name, cls, err_prefix(msg))
        e = self.errs.get(k)
        if e is None:
            self.errs[k] = [1, msg[:200]]
        else:
            e[0] += 1


def run_worker(cfg, node, port, wid, end, stop, out):
    """Send pipelined mixed commands to one node until the load phase ends."""
    g = Gen(cfg, node, wid, cfg['seed'] * 1000003 + port * 131 + wid)
    st = WStats()
    model = Model()
    conn = None
    depth = cfg['depth']
    rate = cfg['rate']
    slow_s = cfg['slow_ms'] / 1000.0
    mk_t = array.array('d')
    mk_n = array.array('q')
    nxt = time.time()
    while time.time() < end and not stop.is_set():
        if conn is None:
            try:
                conn = Conn(HOST, port, 20.0)
            except OSError as e:
                st.conn_errors += 1
                st.conn_err_msgs['connect: %s' % type(e).__name__] += 1
                time.sleep(0.25)
                continue
        n0 = g.n
        ops = [g.op() for _ in range(depth)]
        t_send = time.time()
        if g.n > n0 and (not mk_t or t_send - mk_t[-1] >= TOKEN_MARK_S):
            mk_t.append(t_send)
            mk_n.append(n0)
        cmds = []
        for o in ops:
            if o.multi:
                cmds.append(['MULTI'])
                cmds.extend(o.cmds)
                cmds.append(['EXEC'])
            else:
                cmds.extend(o.cmds)
        reps = []
        t0 = time.time()
        failed = None
        try:
            conn.send(cmds)
            for _ in cmds:
                reps.append(conn.read())
        except (OSError, ConnectionError) as e:
            failed = e
        dt = time.time() - t0
        if failed is None:
            st.lat.append(dt * 1000)
            if dt >= slow_s:
                st.slow.append((t0, dt * 1000))
        pos = 0
        for o in ops:
            n = o.ncmds()
            if pos + n > len(reps):
                st.maybe_ops += 1
                if o.items:
                    model.maybe(o.items)
                pos += n
                continue
            rr = reps[pos:pos + n]
            pos += n
            st.calls[o.name] += 1
            bad = False
            if o.multi:
                cause = False
                for x in rr[:-1]:
                    if isinstance(x, RErr):
                        bad = cause = True
                        st.err(o.name, classify(x, o.family), x)
                ex = rr[-1]
                if isinstance(ex, RErr):
                    bad = True
                    if not (cause and ex.startswith('EXECABORT')):
                        st.err(o.name, classify(ex, o.family), ex)
                elif isinstance(ex, list):
                    for x in ex:
                        if isinstance(x, RErr):
                            st.err(o.name, classify(x, o.family), x)
            else:
                for x in rr:
                    if isinstance(x, RErr):
                        bad = True
                        st.err(o.name, classify(x, o.family), x)
                if o.cb and not isinstance(rr[o.ri], RErr):
                    o.cb(rr[o.ri])
            if o.items:
                if bad:
                    pass
                else:
                    model.ack(o.items)
                    st.acked_ops += 1
        if failed is not None:
            st.conn_errors += 1
            st.conn_err_msgs['%s: %s' % (type(failed).__name__, str(failed)[:60])] += 1
            conn.close()
            conn = None
            time.sleep(0.2)
            continue
        if rate > 0:
            nxt += depth / rate
            d = nxt - time.time()
            if d > 0:
                time.sleep(d)
            else:
                nxt = time.time()
    if conn:
        conn.close()
    out.append((st, model, (g.tag, mk_t, mk_n)))


def node_proc(cfg, node, port, end, stop, pipe):
    """Run the worker threads of one node and send back their merged results."""
    sys.setswitchinterval(0.002)
    outs = []
    ths = []
    for w in range(cfg['workers']):
        t = threading.Thread(target=run_worker, args=(cfg, node, port, w, end, stop, outs))
        t.start()
        ths.append(t)
    for t in ths:
        t.join()
    calls = collections.Counter()
    errs = {}
    lat = array.array('f')
    slow = []
    ce = 0
    cem = collections.Counter()
    maybe = acked = 0
    model = Model()
    marks = {}
    for st, m, (tag, mk_t, mk_n) in outs:
        marks[tag] = (mk_t, mk_n)
        calls.update(st.calls)
        for k, v in st.errs.items():
            e = errs.setdefault(k, [0, v[1]])
            e[0] += v[0]
        lat.extend(st.lat)
        slow.extend(st.slow)
        ce += st.conn_errors
        cem.update(st.conn_err_msgs)
        maybe += st.maybe_ops
        acked += st.acked_ops
        model.merge(m)
    lat = sorted(lat)
    n = len(lat)
    res = {
        'calls': dict(calls), 'errs': errs, 'batches': n,
        'lat_p50': lat[n // 2] if n else 0, 'lat_p99': lat[int(n * 0.99)] if n else 0, 'lat_max': lat[-1] if n else 0,
        'slow': sorted(slow)[:500], 'conn_errors': ce, 'conn_err_msgs': dict(cem), 'maybe_ops': maybe,
        'acked_model_ops': acked, 'model': model, 'token_marks': marks,
    }
    pipe.send(res)
    pipe.close()


class NodeFail(Exception):
    """A check cannot read a node: the node is not ready after --node-wait, or it gives a reply that the check cannot
    use."""

    def __init__(self, node, reason):
        super().__init__('node %s: %s' % (node, reason))
        self.node = node
        self.reason = reason


class NotReadyReply(Exception):
    """The SELECT after a new connection got a LOADING, BUSY, MASTERDOWN or TRYAGAIN reply."""


def not_ready_reply(r):
    """Return True if r is an error reply of a node that cannot serve the command now (LOADING, BUSY, ...)."""
    return isinstance(r, RErr) and r.split(' ', 1)[0] in NOT_READY


def net_reason(e):
    """Return a short text for a network error of a node."""
    if isinstance(e, (socket.timeout, TimeoutError)):
        return 'gives no reply (timeout)'
    if isinstance(e, ConnectionRefusedError):
        return 'refuses the connection'
    if isinstance(e, ConnectionError):
        return 'closed the connection (%s: %s)' % (type(e).__name__, e)
    return 'network error (%s: %s)' % (type(e).__name__, e)


class NodeLink:
    """A connection of a check to one node. It sends only reads, so it can send a command again. If the node answers
    LOADING, BUSY, MASTERDOWN or TRYAGAIN, gives no reply, or closes the connection, it connects again and sends the
    command again, until the node answers or the node is not ready for --node-wait seconds (Cluster.note_bad). Then it
    raises NodeFail. Each pipeline starts with a PING: a node that loads its data answers SELECT, INFO and DEBUG
    DIGEST with the part that it has loaded, but it answers PING with LOADING. 'epoch' counts the failures, so a SCAN
    can start again from cursor 0. The SELECT of a database stays after a new connection."""

    def __init__(self, cl, i, what):
        self.cl = cl
        self.i = i
        self.name = cl.names[i]
        self.what = what
        self.c = None
        self.db = None
        self.epoch = 0
        self.t_send = 0.0
        self.cmd_name = ''

    def close(self):
        if self.c:
            self.c.close()
            self.c = None

    def _on_wait(self, waited):
        if self.cl.note_bad(self.i, 'gives no reply to %s for %.0f s' % (self.cmd_name, waited), self.what,
                            self.t_send):
            raise TimeoutError('no reply in --node-wait')

    def pipe(self, cmds):
        while True:
            lost = self.cl.lost.get(self.name)
            if lost:
                raise NodeFail(self.name, lost)
            self.cmd_name = ' '.join(str(x) for x in cmds[0][:2]) if cmds[0][0] == 'DEBUG' else str(cmds[0][0])
            self.t_send = time.time()
            try:
                if self.c is None:
                    self.c = Conn(HOST, self.cl.ports[self.i], self.cl.a.node_wait + WAIT_STEP, self._on_wait)
                    if self.db is not None:
                        r = self.c.cmd('SELECT', self.db)
                        if not_ready_reply(r):
                            raise NotReadyReply(r)
                        if isinstance(r, RErr):
                            raise NodeFail(self.name, 'SELECT %s replied %s' % (self.db, r))
                reps = self.c.pipe([['PING']] + list(cmds))
                bad = next((r for r in reps if not_ready_reply(r)), None)
                reps = reps[1:]
                if bad is None:
                    self.cl.note_ok(self.i)
                    if cmds[-1][0] == 'SELECT' and not isinstance(reps[-1], RErr):
                        self.db = cmds[-1][1]
                    return reps
                reason = 'replies %s' % fmt(bad, 80)
            except NotReadyReply as e:
                self.close()
                reason = 'replies %s' % fmt(e.args[0], 80)
            except (OSError, ConnectionError) as e:
                self.close()
                reason = net_reason(e)
            self.epoch += 1
            if self.cl.note_bad(self.i, reason, self.what, self.t_send):
                self.close()
                raise NodeFail(self.name, self.cl.lost[self.name])
            time.sleep(1.0)

    def cmd(self, *args):
        return self.pipe([args])[0]


class Cluster:
    """The set of local MM nodes."""

    def __init__(self, a, run_dir):
        self.a = a
        self.run = run_dir
        self.names = [chr(ord('a') + i) for i in range(a.nodes)]
        self.ports = [a.base_port + i for i in range(a.nodes)]
        self.dirs = [os.path.join(run_dir, 'nodes', n) for n in self.names]
        self.pids = [0] * a.nodes
        self.srv = os.path.join(a.src, 'valkey-server')
        self.topo = self.topo_cmds()
        self.lock = threading.Lock()
        self.bad = {}
        self.lost = {}

    def note_bad(self, i, reason, what, since=None):
        """Record that node i cannot serve a read of a check now. The wait for a node starts at its first failure and
        ends when the node answers (note_ok). A node that is not ready for --node-wait seconds is lost: it stays lost,
        and each later read of a check fails at once. Return True if the node is lost."""
        nn = self.names[i]
        now = time.time()
        with self.lock:
            if nn in self.lost:
                return True
            st = self.bad.get(i)
            if st is None:
                st = self.bad[i] = {'since': min(since or now, now), 'logged': now}
                plog('%s: node %s %s. Wait until it answers, at most %d s (--node-wait).' % (
                    what, nn, reason, self.a.node_wait))
            st['reason'] = reason
            waited = now - st['since']
            if waited >= self.a.node_wait:
                self.lost[nn] = 'not ready after %.0f s (--node-wait %d): %s, in the %s' % (
                    waited, self.a.node_wait, reason, what)
                plog('%s: node %s %s' % (what, nn, self.lost[nn]))
                return True
            if now - st['logged'] >= 15:
                st['logged'] = now
                plog('%s: node %s %s. The wait continues: %.0f s of %d s.' % (what, nn, reason, waited,
                                                                               self.a.node_wait))
        return False

    def note_ok(self, i):
        """Record that node i answered a read of a check."""
        if i not in self.bad:
            return
        with self.lock:
            st = self.bad.pop(i, None)
        if st:
            plog('node %s answers again after %.1f s' % (self.names[i], time.time() - st['since']))

    def link_to(self, i, what):
        return NodeLink(self, i, what)

    def topo_cmds(self):
        n = self.a.nodes
        t = self.a.topology
        res = {i: [] for i in range(n)}
        if t == 'tester':
            res[0] = [['REPLICAOF', HOST, self.ports[1]]]
            res[1] = [['REPLICAOF', HOST, self.ports[2]]]
            res[2] = [['REPLICAOF', HOST, self.ports[1]]]
            return res
        for i in range(n):
            if t in ('mesh', 'pair'):
                peers = [j for j in range(n) if j != i]
            else:
                peers = [j for j in (i - 1, i + 1) if 0 <= j < n]
            res[i] = [['REPLICAOF', 'ADD', HOST, self.ports[j]] for j in peers]
        return res

    def args(self, i):
        a = ['--port', self.ports[i], '--dir', self.dirs[i], '--save', '', '--appendonly', 'no', '--daemonize', 'yes',
             '--logfile', os.path.join(self.dirs[i], 'log'), '--active-replica', 'yes', '--multi-master', 'yes',
             '--replica-read-only', 'no', '--repl-diskless-sync-delay', '0', '--enable-debug-command', 'local',
             '--watchdog-period', '1000']
        if self.a.server_args:
            a += self.a.server_args.split()
        return [self.srv] + [str(x) for x in a]

    def conn(self, i, timeout=10.0):
        return Conn(HOST, self.ports[i], timeout)

    def alive(self, i):
        try:
            c = self.conn(i, 3)
            r = c.cmd('PING')
            c.close()
            return r == 'PONG'
        except (OSError, ConnectionError):
            return False

    def start_node(self, i):
        """Start node i and wait until it answers PING with PONG. A node that does not accept connections yet, or
        that answers LOADING while it loads its RDB or AOF, is starting: the wait continues for at most --node-wait
        seconds. The wait fails at once when the process of the node stops, or when the harness cannot find the
        process of the node 15 s after the start."""
        os.makedirs(self.dirs[i], exist_ok=True)
        p = subprocess.run(self.args(i), capture_output=True, text=True)
        if p.returncode != 0:
            raise RuntimeError('start %s failed: %s' % (self.names[i], p.stderr or p.stdout))
        nn = self.names[i]
        old = self.pids[i]
        t = logged = time.time()
        pid = 0
        while True:
            if not pid:
                pid = self.find_pid(i, old)
            state = self.start_state(i)
            waited = time.time() - t
            if state == 'up':
                break
            if pid and not self.pid_is_node(pid, i):
                raise RuntimeError('node %s stopped %.1f s after its start (pid %d, last state: %s), see %s' % (
                    nn, waited, pid, state, os.path.join(self.dirs[i], 'log')))
            if not pid and waited >= 15:
                raise RuntimeError('node %s has no valkey-server process %.1f s after its start (last state: %s), '
                                   'see %s' % (nn, waited, state, os.path.join(self.dirs[i], 'log')))
            if waited >= self.a.node_wait:
                raise RuntimeError('node %s did not answer PING with PONG in %.0f s (--node-wait %d), last state: '
                                   '%s' % (nn, waited, self.a.node_wait, state))
            if time.time() - logged >= 15:
                logged = time.time()
                plog('start of node %s: %s after %.0f s. The wait continues, at most %d s (--node-wait).' % (
                    nn, state, waited, self.a.node_wait))
            time.sleep(0.1)
        self.pids[i] = pid or self.find_pid(i, old)
        if time.time() - t >= 15:
            plog('node %s answers PONG %.1f s after its start' % (nn, time.time() - t))

    def start_state(self, i):
        """Return the state of a starting node i: 'up' when it answers PING with PONG, 'loading' when it answers
        LOADING, else a text that tells why there is no PONG."""
        try:
            c = self.conn(i, 3)
        except OSError as e:
            return 'no connection (%s)' % e
        try:
            r = c.cmd('PING')
        except (OSError, ConnectionError) as e:
            return 'no reply to PING (%s %s)' % (type(e).__name__, e)
        finally:
            c.close()
        if r == 'PONG':
            return 'up'
        if isinstance(r, RErr) and r.startswith('LOADING'):
            return 'loading'
        return 'reply %r to PING' % (r,)

    def pid_is_node(self, pid, i):
        """Return True if process pid runs valkey-server with the title of node i (it contains :<port>)."""
        try:
            with open('/proc/%d/cmdline' % pid, 'rb') as f:
                title = f.read()
        except OSError:
            return False
        return b'valkey-server' in title and (b':%d' % self.ports[i]) in title

    def find_pid(self, i, old=0):
        """Return the pid of the valkey-server process of node i, from the process titles in /proc, or 0. The server
        sets its title before it opens its port and before it loads its data. The pid old (a killed process of the
        node that can still exit) does not count."""
        for d in os.listdir('/proc'):
            if d.isdigit() and int(d) != old and self.pid_is_node(int(d), i):
                return int(d)
        return 0

    def link(self, i):
        c = self.conn(i)
        for cm in self.topo[i]:
            r = c.cmd(*cm)
            if isinstance(r, RErr):
                raise RuntimeError('%s on %s: %s' % (' '.join(map(str, cm)), self.names[i], r))
        c.close()

    def ready(self, i, timeout=40):
        t = time.time()
        last = {}
        while time.time() - t < timeout:
            try:
                c = self.conn(i)
                last = parse_info(c.cmd('INFO', 'multimaster'))
                c.close()
                if last.get('mm_status') == 'ok' and last.get('mm_ready') == '1':
                    return True, last
            except (OSError, ConnectionError):
                pass
            time.sleep(0.3)
        return False, last

    def stop_all(self):
        for i in range(self.a.nodes):
            try:
                c = self.conn(i, 5)
                c.send([['SHUTDOWN', 'NOSAVE']])
                c.close()
            except (OSError, ConnectionError):
                pass
        t = time.time()
        while time.time() - t < 10 and any(self.own_pid(i) for i in range(self.a.nodes)):
            time.sleep(0.2)
        for i in range(self.a.nodes):
            if self.own_pid(i):
                plog('node %s did not stop after SHUTDOWN in 10 s: kill -9 of pid %d' % (self.names[i], self.pids[i]))
                try:
                    os.kill(self.pids[i], signal.SIGKILL)
                except OSError:
                    pass

    def own_pid(self, i):
        """Return True if the process of node i (the pid that the harness started) still runs. A node that does not
        answer (stopped, or in a long stall) still has its process. The check reads the process title, so a pid that
        another process got later does not count."""
        if not self.pids[i]:
            return False
        return self.pid_is_node(self.pids[i], i)


class Prober(threading.Thread):
    """Measure the time of PING and INFO multimaster on a separate connection at each interval."""

    def __init__(self, cl, i, stop, interval=0.2):
        super().__init__(daemon=True)
        self.cl = cl
        self.i = i
        self.stop_ev = stop
        self.interval = interval
        self.rows = []
        self.errors = []

    def run(self):
        c = None
        n = 0
        while not self.stop_ev.is_set():
            t0 = time.time()
            try:
                if c is None or n % 50 == 0:
                    if c:
                        c.close()
                    c = self.cl.conn(self.i, 15)
                s = time.perf_counter()
                c.cmd('PING')
                p = (time.perf_counter() - s) * 1000
                s = time.perf_counter()
                r = c.cmd('INFO', 'multimaster')
                q = (time.perf_counter() - s) * 1000
                if isinstance(r, RErr):
                    self.errors.append((t0, str(r)))
                self.rows.append((t0, p, q))
            except (OSError, ConnectionError) as e:
                self.errors.append((t0, '%s %s' % (type(e).__name__, e)))
                if c:
                    c.close()
                c = None
                time.sleep(0.2)
            n += 1
            d = self.interval - (time.time() - t0)
            if d > 0:
                self.stop_ev.wait(d)
        if c:
            c.close()


class Sampler(threading.Thread):
    """Write INFO sections of each node to samples.jsonl every few seconds."""

    def __init__(self, cl, path, stop, interval=5.0, sections=('multimaster', 'replication', 'memory')):
        super().__init__(daemon=True)
        self.cl = cl
        self.path = path
        self.stop_ev = stop
        self.interval = interval
        self.sections = sections
        self.label = None

    def sample(self):
        with open(self.path, 'a') as f:
            for i in range(self.cl.a.nodes):
                row = {'t': time.time(), 'node': self.cl.names[i]}
                if self.label:
                    row['label'] = self.label
                try:
                    c = self.cl.conn(i, 10)
                    for sec in self.sections:
                        row[sec] = parse_info(c.cmd('INFO', sec))
                    c.close()
                except (OSError, ConnectionError) as e:
                    row['error'] = str(e)
                f.write(json.dumps(row) + '\n')

    def run(self):
        while not self.stop_ev.is_set():
            self.sample()
            self.stop_ev.wait(self.interval)


class Faults(threading.Thread):
    """Cause faults on the nodes during the load phase."""

    def __init__(self, cl, stop, end, kinds, interval, seed):
        super().__init__(daemon=True)
        self.cl = cl
        self.stop_ev = stop
        self.end = end
        self.kinds = kinds
        self.interval = interval
        self.r = random.Random(seed)
        self.log = []

    def run(self):
        while not self.stop_ev.wait(self.interval):
            if time.time() > self.end - 8:
                break
            kind = self.r.choice(self.kinds)
            i = self.r.randrange(self.cl.a.nodes)
            f = {'t': time.time(), 'node': self.cl.names[i], 'kind': kind, 'detail': ''}
            try:
                self.do(kind, i, f)
            except Exception as e:
                f['detail'] += ' ERROR %s: %s' % (type(e).__name__, e)
            f['end'] = time.time()
            self.log.append(f)
            plog('fault %s on %s %s (%.1fs)' % (kind, f['node'], f['detail'].strip(), f['end'] - f['t']))

    def do(self, kind, i, f):
        cl = self.cl
        if kind == 'kill':
            f['kill_t'] = time.time()
            os.kill(cl.pids[i], signal.SIGKILL)
            t = time.time()
            while cl.alive(i) and time.time() - t < 5:
                time.sleep(0.05)
            time.sleep(0.5)
            cl.start_node(i)
            cl.link(i)
            ok, _ = cl.ready(i, 40)
            f['detail'] = 'restarted, ready=%s' % ok
        elif kind == 'link':
            ty = self.r.choice(['master', 'replica'])
            c = cl.conn(i)
            r = c.cmd('CLIENT', 'KILL', 'TYPE', ty)
            c.close()
            f['detail'] = 'CLIENT KILL TYPE %s -> %s' % (ty, r)
        elif kind == 'sleep':
            self.stall(i, f)
        elif kind == 'bgsave':
            c = cl.conn(i, 15)
            r = c.cmd('BGSAVE')
            c.close()
            f['detail'] = 'BGSAVE -> %s' % r
        elif kind == 'fullsync':
            self.fullsync(i, f)

    def stall(self, i, f):
        """Stop node i for STALL_S seconds with DEBUG SLEEP. Each node runs with --watchdog-period 1000, and the SIGALRM
        of the software watchdog ends the nanosleep of DEBUG SLEEP early (also in Valkey without multi-master): a
        DEBUG SLEEP 2 stopped the node for about 1 s only. So one pipeline sets watchdog-period 0, sleeps, and sets the
        old period again. The node reads the three commands at once and runs them without events between them. The
        detail shows the measured stop time. The multi-master branch sleeps the full time since its DEBUG SLEEP fix,
        but --src can name stock Valkey or an older build, so the pipeline stays; it also keeps a WATCHDOG stack trace
        of each sleep fault out of the node log."""
        c = self.cl.conn(i, STALL_S + 15)
        try:
            r = c.cmd('CONFIG', 'GET', 'watchdog-period')
            wd = r[1] if isinstance(r, list) and len(r) == 2 else '1000'
            t0 = time.monotonic()
            r = c.pipe([['CONFIG', 'SET', 'watchdog-period', 0], ['DEBUG', 'SLEEP', STALL_S],
                        ['CONFIG', 'SET', 'watchdog-period', wd]])
            dt = time.monotonic() - t0
        finally:
            c.close()
        f['detail'] = 'DEBUG SLEEP %d -> %s in %.2f s (watchdog-period 0 -> %s, back to %s -> %s)' % (
            STALL_S, r[1], dt, r[0], wd, r[2])

    def sync_full(self, skip):
        """Return the sum of sync_full (full syncs that a node served) of all nodes except node skip."""
        n = 0
        for j in range(self.cl.a.nodes):
            if j == skip:
                continue
            try:
                c = self.cl.conn(j, 10)
                n += int(parse_info(c.cmd('INFO', 'stats')).get('sync_full', 0))
                c.close()
            except (OSError, ConnectionError, ValueError):
                pass
        return n

    def fullsync(self, i, f):
        """Force a full sync of node i. 'wipe': kill -9, remove the data files (not the log, mm-node.local and
        repl-masters.local), start, link.
        'relink': REPLICAOF REMOVE and ADD of the upstream of the primary link (master_port in INFO replication); the
        node keeps its data, so the full sync merges."""
        cl = self.cl
        adds = [cm for cm in cl.topo[i] if len(cm) == 4 and cm[1] == 'ADD']
        mode = 'wipe' if not adds or self.r.random() < 0.5 else 'relink'
        before = self.sync_full(i)
        if mode == 'wipe':
            f['killed'] = True
            f['kill_t'] = time.time()
            os.kill(cl.pids[i], signal.SIGKILL)
            t = time.time()
            while cl.alive(i) and time.time() - t < 5:
                time.sleep(0.05)
            gone = []
            for fn in os.listdir(cl.dirs[i]):
                if fn in ('log', 'mm-node.local', 'repl-masters.local'):
                    continue
                path = os.path.join(cl.dirs[i], fn)
                if os.path.isdir(path):
                    shutil.rmtree(path, ignore_errors=True)
                else:
                    os.unlink(path)
                gone.append(fn)
            cl.start_node(i)
            cl.link(i)
            ok, _ = cl.ready(i, 120)
            f['detail'] = 'wipe (removed %s), restarted, ready=%s' % (','.join(sorted(gone)) or 'nothing', ok)
        else:
            c = cl.conn(i, 30)
            rep = parse_info(c.cmd('INFO', 'replication'))
            prim = [cm for cm in adds if str(cm[3]) == rep.get('master_port')]
            cm = prim[0] if prim else self.r.choice(adds)
            r1 = c.cmd('REPLICAOF', 'REMOVE', cm[2], cm[3])
            time.sleep(0.5)
            r2 = c.cmd('REPLICAOF', 'ADD', cm[2], cm[3])
            c.close()
            ok, _ = cl.ready(i, 120)
            f['detail'] = 'relink %s:%s (REMOVE -> %s, ADD -> %s), ready=%s' % (cm[2], cm[3], r1, r2, ok)
        t = time.time()
        while self.sync_full(i) <= before and time.time() - t < 60:
            time.sleep(0.5)
        f['detail'] += ', sync_full of the other nodes +%d' % (self.sync_full(i) - before)


def fn_libs(c):
    """Return the sorted (name, code) pairs of the function libraries of a node."""
    r = c.cmd('FUNCTION', 'LIST', 'WITHCODE')
    if not isinstance(r, list):
        return [('(reply)', str(r))]
    out = []
    for lib in r:
        d = {lib[j]: lib[j + 1] for j in range(0, len(lib) - 1, 2)}
        out.append((d.get('library_name'), d.get('library_code')))
    return sorted(out)


def load_functions(cl, cfg):
    """Load the function libraries on node a and wait until all nodes have them. If they do not come, load them on each
    node. Keep the FUNCTION DUMP payload for FUNCTION RESTORE. A node that is not ready for --node-wait raises
    NodeFail."""
    c = cl.link_to(0, 'function load')
    try:
        for lib in (LIB_M, LIB_A):
            r = c.cmd('FUNCTION', 'LOAD', 'REPLACE', lib)
            if isinstance(r, RErr):
                raise NodeFail('a', 'FUNCTION LOAD replied %s' % r)
        cfg['fdump'] = c.cmd('FUNCTION', 'DUMP')
        want = fn_libs(c)
    finally:
        c.close()
    links = [cl.link_to(i, 'function load') for i in range(cl.a.nodes)]
    try:
        t = time.time()
        while time.time() - t < 15:
            if all(fn_libs(c) == want for c in links):
                plog('function libraries replicated to all nodes in %.1fs' % (time.time() - t))
                return True
            time.sleep(0.3)
        plog('function libraries not on all nodes after 15s: load them on each node')
        for c in links:
            for lib in (LIB_M, LIB_A):
                r = c.cmd('FUNCTION', 'LOAD', 'REPLACE', lib)
                if isinstance(r, RErr):
                    raise NodeFail(c.name, 'FUNCTION LOAD replied %s' % r)
    finally:
        for c in links:
            c.close()
    return False


def check_functions(cl, timeout=30):
    """Poll until all nodes have the same function libraries. A node that is not ready for --node-wait raises
    NodeFail."""
    t = time.time()
    libs = {}
    links = [cl.link_to(i, 'function check') for i in range(cl.a.nodes)]
    try:
        while time.time() - t < timeout:
            libs = {c.name: fn_libs(c) for c in links}
            if len({repr(v) for v in libs.values()}) == 1:
                return True, {nn: [x[0] for x in v] for nn, v in libs.items()}
            time.sleep(1.0)
    finally:
        for c in links:
            c.close()
    return False, {nn: [(x[0], len(x[1] or ''), hash(x[1]) & 0xffff) for x in v] for nn, v in libs.items()}


def prefill(cl, a):
    """Write about --prefill-mb MB with pipelined real writes, split over all nodes: strings of 1000 bytes and hashes of
    8 fields of 100 bytes. The keys are 'f:<node>:<n>' and 'f:h:<node>:<n>'. The writes set fixed values, so a
    pipeline can go again after a LOADING reply or a lost connection."""
    target = a.prefill_mb * 1024 * 1024 // a.nodes
    errs = []

    def one(i):
        c = cl.link_to(i, 'prefill')
        rnd = random.Random(a.seed * 7 + i)
        done = 0
        n = 0
        try:
            while done < target:
                cmds = []
                for _ in range(200):
                    if rnd.random() < 0.7:
                        args = ['MSET']
                        for _ in range(10):
                            args += ['f:%s:%d' % (cl.names[i], n), ('%d' % n).ljust(1000, rnd.choice('abcdefgh'))]
                            n += 1
                        done += 10 * 1010
                    else:
                        args = ['HSET', 'f:h:%s:%d' % (cl.names[i], n)]
                        for j in range(8):
                            args += ['f%d' % j, ('%d.%d' % (n, j)).ljust(100, rnd.choice('ijklmnop'))]
                        n += 1
                        done += 8 * 110
                    cmds.append(args)
                for r in c.pipe(cmds):
                    if isinstance(r, RErr):
                        errs.append(str(r))
        except NodeFail as e:
            errs.append(str(e))
        finally:
            c.close()
    ths = [threading.Thread(target=one, args=(i,)) for i in range(a.nodes)]
    t = time.time()
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    plog('prefill wrote about %d MB in %.1fs (%d errors%s)' % (a.prefill_mb, time.time() - t, len(errs),
                                                               ', e.g. %s' % errs[0] if errs else ''))
    return not errs


def pctl(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    return s[min(len(s) - 1, int(len(s) * p))]


def wait_converge(cl, timeout, need=3, what='convergence wait'):
    """Poll until the digests of all nodes are equal for 'need' polls in a row. A node that answers LOADING, BUSY,
    MASTERDOWN or TRYAGAIN (also to the PING in front of the poll), gives no reply, or closes the connection is not
    ready. The timeout does not count the time while a node is not ready: a node that loads its data gets the full
    timeout after the load. The wait for a node ends when it answers or when it is lost (--node-wait). The wait stops
    at once when a node is lost. Another error reply is not equal, but it is not a wait for the node. Return
    (converged, seconds to the first equal poll, the last poll of each node)."""
    t0 = time.time()
    good = 0
    first = None
    last = {}
    paused = 0.0
    t_prev = t0
    while True:
        row = {}
        for i, nn in enumerate(cl.names):
            if nn in cl.lost:
                row[nn] = {'error': cl.lost[nn], 'not_ready': True}
                continue
            bad = None
            wait = True
            t_send = time.time()
            try:
                c = Conn(HOST, cl.ports[i], max(20, min(cl.a.node_wait, 120)))
                try:
                    pong, info, dg = c.pipe([['PING'], ['INFO', 'multimaster'], ['DEBUG', 'DIGEST']])
                finally:
                    c.close()
                for r in (pong, info, dg):
                    if isinstance(r, RErr):
                        bad = 'replies %s' % fmt(r, 80)
                        wait = not_ready_reply(r)
                        break
            except (OSError, ConnectionError) as e:
                bad = net_reason(e)
            if bad:
                row[nn] = {'error': bad, 'not_ready': wait}
                if wait:
                    cl.note_bad(i, bad, what, t_send)
                else:
                    cl.note_ok(i)
                continue
            cl.note_ok(i)
            info = parse_info(info)
            row[nn] = {'mm_digest': info.get('mm_digest'), 'digest': dg, 'mm_status': info.get('mm_status'),
                       'mm_ops_entries': info.get('mm_ops_entries'),
                       'mm_pending_frames': info.get('mm_pending_frames'),
                       'mm_divergence_detected': info.get('mm_divergence_detected')}
        last = row
        vals = list(row.values())
        okp = all('error' not in v for v in vals) and len({v['digest'] for v in vals}) == 1 and \
            len({v['mm_digest'] for v in vals}) == 1
        now = time.time()
        if any(v.get('not_ready') for v in vals):
            paused += now - t_prev
        t_prev = now
        if okp:
            if good == 0:
                first = now - t0
            good += 1
        else:
            good = 0
            first = None
        if good >= need or cl.lost or now - t0 - paused >= timeout:
            if paused >= 1:
                plog('%s: %.0f s of the wait were for a node that was not ready (not counted in the timeout)' % (
                    what, paused))
            return good >= need, first, last
        time.sleep(1.0)


def not_ready_text(cl, row=None):
    """Return a text that names the nodes that are lost or not ready ('' if none)."""
    out = ['node %s %s' % (nn, r) for nn, r in sorted(cl.lost.items())]
    for nn, v in sorted((row or {}).items()):
        if 'error' in v and nn not in cl.lost:
            out.append('node %s %s' % (nn, v['error']))
    return '. '.join(out)


def fmt(v, n=120):
    s = str(v)
    return s if len(s) <= n else s[:n] + '...(%d)' % len(s)


def num_expected(m, key, field=''):
    e = m.num.get((key, field), [0, 0, 0])
    return e[0], e[0] + e[2], e[0] + e[1]


def check_model(cl, model, a, lost=None):
    """Compare each node with the expected values of the model keys. Return the mismatches, and the problems that stop
    the check of a key or a node: an error reply, a reply in a wrong form, or a node that is not ready (--node-wait).
    The check continues with the next key or node. The acked elements that a node does not have go into the set lost."""
    mism = []
    probs = []
    for i, nn in enumerate(cl.names):
        c = cl.link_to(i, 'model check')
        try:
            check_model_node(c, nn, model, a, mism, probs, lost)
        except NodeFail as e:
            probs.append('node %s not checked: %s' % (nn, e.reason))
        finally:
            c.close()
    return mism, probs


def check_model_node(c, nn, model, a, mism, probs, lost=None):
    """Compare one node with the expected values of the model keys."""

    def add(key, kind, exp, got, delta='', hard=True):
        mism.append({'key': key, 'node': nn, 'kind': kind, 'expected': fmt(exp), 'got': fmt(got),
                     'delta': fmt(delta), 'hard': hard})

    def setcheck(key, got_list, dupcheck=True):
        acked, maybe = model.sets.get(key, [set(), set()])
        gs = set(got_list)
        if dupcheck and len(gs) != len(got_list):
            add(key, 'duplicates', 'unique elements', '%d elements, %d unique' % (len(got_list), len(gs)),
                len(got_list) - len(gs))
        miss = acked - gs
        extra = gs - acked - maybe
        if miss and lost is not None:
            lost.update(miss)
        if miss:
            add(key, 'missing elements', '%d acked' % len(acked), '%d missing, e.g. %s' % (len(miss), sorted(miss)[:5]),
                -len(miss))
        if extra:
            add(key, 'unexpected elements', '%d acked' % len(acked),
                '%d extra, e.g. %s' % (len(extra), sorted(extra)[:5]), len(extra))

    def rd(key, *cmd):
        r = c.cmd(*cmd)
        if isinstance(r, RErr):
            raise ValueError('%s replied %s' % (cmd[0], fmt(r, 100)))
        return r

    def counter(key):
        r = rd(key, 'GET', key)
        exp, lo, hi = num_expected(model, key)
        got = int(r) if r is not None else 0
        if not lo <= got <= hi:
            add(key, 'counter', exp if lo == hi else '%d..%d' % (lo, hi), got, got - exp)

    def hashf(key):
        r = rd(key, 'HGETALL', key)
        h = {r[j]: int(r[j + 1]) for j in range(0, len(r), 2)}
        fl = {f for (kk, f) in model.num if kk == key}
        for f in sorted(fl | set(h)):
            exp, lo, hi = num_expected(model, key, f)
            got = h.get(f, 0)
            if not lo <= got <= hi:
                add(key + ' ' + f, 'hash field', exp if lo == hi else '%d..%d' % (lo, hi), got, got - exp)

    def zset(key):
        r = rd(key, 'ZRANGE', key, 0, -1, 'WITHSCORES')
        z = {r[j]: float(r[j + 1]) for j in range(0, len(r), 2)}
        ms = {f for (kk, f) in model.num if kk == key}
        for f in sorted(ms | set(z)):
            exp, lo, hi = num_expected(model, key, f)
            got = z.get(f, 0.0)
            if not lo - 1e-9 <= got <= hi + 1e-9:
                add(key + ' ' + f, 'zset member', exp if lo == hi else '%d..%d' % (lo, hi), got, got - exp)

    def stream(key):
        ents = []
        last = '-'
        while True:
            part = rd(key, 'XRANGE', key, last, '+', 'COUNT', 2000)
            if not part:
                break
            ents += part
            if len(part) < 2000:
                break
            last = '(' + part[-1][0]
        toks = [e[1][1] for e in ents]
        exp, lo, hi = num_expected(model, key, '#')
        if not lo <= len(ents) <= hi:
            add(key, 'stream length', exp if lo == hi else '%d..%d' % (lo, hi), len(ents), len(ents) - exp)
        setcheck(key, toks)

    def hll(key):
        r = rd(key, 'PFCOUNT', key)
        acked, maybe = model.sets.get(key, [set(), set()])
        exp = len(acked)
        tol = max(1.0, exp * a.hll_tol)
        hard_tol = max(1.0, exp * a.hll_tol * 2.5)
        if not exp - len(maybe) - tol <= r <= exp + len(maybe) + tol:
            add(key, 'hll cardinality (%.2f%%)' % (100.0 * (r - exp) / exp if exp else 0), exp, r, r - exp,
                hard=not (abs(r - exp) <= hard_tol + len(maybe)))

    def append(key):
        r = rd(key, 'GET', key)
        setcheck(key, [x + ';' for x in (r or '').split(';') if x])

    checks = [('c', counter), ('h', hashf), ('s', lambda k: setcheck(k, rd(k, 'SMEMBERS', k))),
              ('l', lambda k: setcheck(k, rd(k, 'LRANGE', k, 0, -1))), ('z', zset), ('x', stream), ('p', hll),
              ('a', append)]
    for k in range(a.model_keys):
        for fam, fn in checks:
            key = 'm:%s:%d' % (fam, k)
            try:
                fn(key)
            except (ValueError, TypeError, IndexError, AttributeError) as e:
                probs.append('node %s %s: %s' % (nn, key, fmt(e, 160)))


def token_time(marks, tok):
    """Return the node of a model token and the time of the pipeline that sent it, or None if the token is not a token
    of a worker (a shared set member) or its worker sent no marks. A worker keeps one mark (send time, last token
    before the pipeline) each TOKEN_MARK_S seconds: the pipeline of the token went at most TOKEN_MARK_S after the mark."""
    m = TOKEN_RE.match(tok)
    if m is None:
        return None
    mk = marks.get('%s.%s' % (m.group(1), m.group(2)))
    if mk is None or not mk[1]:
        return None
    i = bisect.bisect_left(mk[1], int(m.group(3))) - 1
    return m.group(1), mk[0][max(i, 0)]


def explain_kill_losses(lost, marks, flog, window):
    """Find out if each acked model token that a node does not have is a write that a kill -9 can lose: the killed node
    accepted it in the window (seconds) before its kill and had not sent it yet. Without persistence such a write is
    gone. A token of another node, or of the killed node from before the window or from after its restart, is a loss
    that no kill -9 explains. Shared set members have no time: they count as not attributed."""
    kills = collections.defaultdict(list)
    for f in flog:
        if f['kind'] == 'kill' or f.get('killed'):
            kills[f['node']].append(f.get('kill_t', f['t']))
    res = {'window_s': window, 'tokens': len(lost), 'explained': 0, 'unexplained': 0, 'unattributed': 0,
           'unexplained_samples': [], 'per_kill': []}
    per = {}
    for tok in sorted(lost):
        tt = token_time(marks, tok)
        if tt is None:
            res['unattributed'] += 1
            continue
        node, t = tt
        hit = [k for k in kills.get(node, []) if k - window - TOKEN_MARK_S <= t <= k]
        if not hit:
            res['unexplained'] += 1
            if len(res['unexplained_samples']) < 10:
                res['unexplained_samples'].append('%s (sent %s)' % (tok, now_str(t)))
            continue
        res['explained'] += 1
        e = per.setdefault((node, hit[0]), [0, 0.0, None])
        e[0] += 1
        e[1] = max(e[1], hit[0] - t)
        e[2] = hit[0] - t if e[2] is None else min(e[2], hit[0] - t)
    for (node, k), (n, oldest, newest) in sorted(per.items(), key=lambda x: x[0][1]):
        res['per_kill'].append({'node': node, 'kill': now_str(k), 'tokens': n, 'oldest_s': round(oldest, 3),
                                'newest_s': round(max(newest, 0.0), 3)})
    return res


def hash_items(c, key):
    """Return the sorted (field, value) pairs of a hash. A field with a TTL gets '@<expire time in ms>' after the value."""
    r = c.cmd('HGETALL', key)
    if not isinstance(r, list):
        return [('(reply)', str(r))]
    fl = [r[j] for j in range(0, len(r), 2)]
    ex = c.cmd('HPEXPIRETIME', key, 'FIELDS', len(fl), *fl) if fl else []
    if not isinstance(ex, list):
        ex = [-1] * len(fl)
    return sorted((r[2 * j], r[2 * j + 1] + ('@%s' % ex[j] if isinstance(ex[j], int) and ex[j] >= 0 else ''))
                  for j in range(len(fl)))


def path_items(c, key):
    """Return the sorted (path, field, value) triples of a path hash."""
    paths = []
    cur = '0'
    while True:
        r = c.cmd('PHPATHSCAN', key, cur, 'COUNT', 1000)
        if not isinstance(r, list):
            break
        cur = r[0]
        paths += r[1]
        if cur == '0':
            break
    out = []
    for p in paths:
        r = c.cmd('PHGETALL', key, p)
        if isinstance(r, list):
            out += [(p, r[j], r[j + 1]) for j in range(0, len(r), 2)]
    return sorted(out)


def dump_val(c, key, typ):
    """Return the first elements of a key for the report. An error reply shows as its text."""
    if typ == 'string':
        return fmt(c.cmd('GET', key), 200)
    if typ == 'hash':
        return hash_items(c, key)[:20]
    if typ == 'pathhash':
        return path_items(c, key)[:20]
    cmds = {'list': [['LRANGE', key, 0, 19]], 'set': [['SMEMBERS', key]],
            'zset': [['ZRANGE', key, 0, 19, 'WITHSCORES']],
            'stream': [['XLEN', key], ['XRANGE', key, '-', '+', 'COUNT', 20]]}.get(typ)
    if not cmds:
        return None
    r = c.pipe(cmds)
    bad = [x for x in r if isinstance(x, RErr)]
    if bad:
        return str(bad[0])
    if typ == 'set':
        return sorted(r[0])[:20]
    return r if typ == 'stream' else r[0]


def full_elems(c, key, typ):
    """Return all elements of a key, to find the missing elements. None for another type or an error reply."""
    if typ == 'hash':
        items = hash_items(c, key)
        return None if items and items[0][0] == '(reply)' else {'%s=%s' % x for x in items}
    if typ == 'pathhash':
        return {'%s|%s=%s' % x for x in path_items(c, key)}
    cmd = {'set': ['SMEMBERS', key], 'zset': ['ZRANGE', key, 0, -1, 'WITHSCORES'],
           'list': ['LRANGE', key, 0, -1]}.get(typ)
    if not cmd:
        return None
    r = c.cmd(*cmd)
    if not isinstance(r, list):
        return None
    if typ == 'set':
        return set(r)
    if typ == 'zset':
        return {'%s=%s' % (r[j], r[j + 1]) for j in range(0, len(r), 2)}
    return collections.Counter(r)


def scan_keys(c, pat=None):
    """Return all keys of the selected database (only the keys that match pat, if given). If the connection had a
    failure during the scan (c.epoch changed: the node can have loaded its data again), scan again from cursor 0. A
    reply that is not a SCAN reply raises NodeFail."""
    while True:
        epoch = c.epoch
        keys = set()
        cur = '0'
        while True:
            r = c.cmd('SCAN', cur, 'COUNT', 1000, *(('MATCH', pat) if pat else ()))
            if not (isinstance(r, list) and len(r) == 2 and isinstance(r[1], list)):
                raise NodeFail(c.name, 'SCAN replied %s' % fmt(r, 100))
            cur = r[0]
            keys.update(r[1])
            if cur == '0' or c.epoch != epoch:
                break
        if c.epoch == epoch:
            return keys
        plog('%s: node %s had a failure during SCAN. The SCAN starts again at cursor 0.' % (c.what, c.name))


def digest_pass(cl, conns, keys):
    """Return {key: {node: (type, digest)}} for the keys that differ."""
    diff = {}
    keys = sorted(keys)
    res = [dict() for _ in conns]
    for ci, c in enumerate(conns):
        for s in range(0, len(keys), 400):
            chunk = keys[s:s + 400]
            cmds = []
            for k in chunk:
                cmds += [['TYPE', k], ['DEBUG', 'DIGEST-VALUE', k]]
            r = c.pipe(cmds)
            for j, k in enumerate(chunk):
                res[ci][k] = (r[2 * j], str(r[2 * j + 1]))
    for k in keys:
        vals = [res[ci][k] for ci in range(len(conns))]
        if len(set(vals)) > 1:
            diff[k] = {cl.names[ci]: vals[ci] for ci in range(len(conns))}
    return diff


def empty_diff(error=None):
    """Return the result of a key diff that did not run (or did not end)."""
    d = {'total_keys': 0, 'diff_count': 0, 'only_on_some_nodes': 0, 'transient_resolved': 0, 'hll_cache_only': 0,
         'keys_per_node': {}, 'diffs': []}
    if error:
        d['error'] = error
    return d


def check_diff(cl, a):
    """Compare each key of each database that the run uses on all nodes. A key outside db 0 shows as '<db>/<key>'.
    A node that is not ready for --node-wait raises NodeFail."""
    conns = [cl.link_to(i, 'key diff') for i in range(a.nodes)]
    try:
        return check_diff_dbs(cl, a, conns)
    finally:
        for c in conns:
            c.close()


def check_diff_dbs(cl, a, conns):
    counts = {nn: 0 for nn in cl.names}
    tot = empty_diff()
    out = []
    for db in range(NDB):
        for c in conns:
            r = c.cmd('SELECT', db)
            if isinstance(r, RErr):
                raise NodeFail(c.name, 'SELECT %d replied %s' % (db, r))
        per = [scan_keys(c) for c in conns]
        allk = set().union(*per)
        for i in range(a.nodes):
            counts[cl.names[i]] += len(per[i])
        tot['total_keys'] += len(allk)
        diff = digest_pass(cl, conns, allk)
        for _ in range(3):
            if not diff:
                break
            time.sleep(1.0)
            nd = digest_pass(cl, conns, diff.keys())
            tot['transient_resolved'] += len(diff) - len(nd)
            diff = nd
        for k in list(diff):
            vals = diff[k]
            if all(v[0] == 'string' for v in vals.values()):
                regs = set()
                for c in conns:
                    h = c.cmd('GETRANGE', k, 0, 3)
                    regs.add(None if h != 'HYLL' else str(c.cmd('PFDEBUG', 'GETREG', k)))
                if len(regs) == 1 and None not in regs:
                    del diff[k]
                    tot['hll_cache_only'] += 1
        tot['diff_count'] += len(diff)
        for k in sorted(diff):
            e = {'key': k if db == 0 else '%d/%s' % (db, k), 'nodes': {}}
            types = set()
            for i, nn in enumerate(cl.names):
                typ, dg = diff[k][nn]
                types.add(typ)
                c = conns[i]
                ent = {'type': typ, 'digest': dg[:12], 'pttl': c.cmd('PTTL', k)}
                if typ != 'none':
                    ent['value'] = dump_val(c, k, typ)
                e['nodes'][nn] = ent
            present = [nn for nn in cl.names if e['nodes'][nn]['type'] != 'none']
            if len(present) < len(cl.names):
                e['only_on'] = present
                tot['only_on_some_nodes'] += 1
            if len(out) < 100 and len(types - {'none'}) == 1:
                typ = (types - {'none'}).pop()
                sets = {}
                for i, nn in enumerate(cl.names):
                    if e['nodes'][nn]['type'] == typ:
                        sets[nn] = full_elems(conns[i], k, typ)
                if sets and all(v is not None for v in sets.values()):
                    hint = {}
                    allv = set()
                    for v in sets.values():
                        allv |= set(v.keys()) if isinstance(v, collections.Counter) else v
                    for nn, v in sets.items():
                        have = set(v.keys()) if isinstance(v, collections.Counter) else v
                        miss = sorted(allv - have)
                        if miss:
                            hint[nn] = {'missing_count': len(miss), 'missing_sample': miss[:8]}
                        if isinstance(v, collections.Counter):
                            hint.setdefault(nn, {})['len'] = sum(v.values())
                    if hint:
                        e['hint'] = hint
            out.append(e)
    tot['keys_per_node'] = counts
    tot['diffs'] = out
    return tot


def stall_fault(f):
    """Return True if the fault stops the node for a time: a WATCHDOG line or a slow probe in its window is explained."""
    return f['kind'] in ('sleep', 'kill') or bool(f.get('killed'))


LOG_PATTERNS = ['WATCHDOG', 'crashed', 'Assertion', 'panic', 'MASTER aborted', 'Unexpected', 'divergence',
                'digests are different']
SIG_RE = re.compile(r'signal-handler \((\d+)\)')
TS_RE = re.compile(r'(\d{1,2} \w{3} \d{4} \d\d:\d\d:\d\d)')


def main_thread_stack(lines, start):
    """Return the EIP part and the main thread part of the stack trace after a WATCHDOG line, as one string. The main
    thread header ends with ' *'. Each part ends at an empty line. The search stops at STACK TRACE DONE."""
    out = []
    inside = False
    for ln in lines[start:start + 600]:
        if 'STACK TRACE DONE' in ln:
            break
        if ln.startswith('EIP:') or re.match(r'^\d+ .*\*$', ln):
            inside = True
        elif not ln.strip():
            inside = False
        if inside:
            out.append(ln)
    return '\n'.join(out)


HARNESS_DEBUG_FUNCS = ('computeDatasetDigest', 'xorObjectDigest', 'replicationMMDigestCheck')


def harness_debug_stack(main):
    """Return True if the main thread stack shows a DEBUG command that the harness sends itself."""
    return 'debugCommand' in main and any(f in main for f in HARNESS_DEBUG_FUNCS)


def check_logs(cl, faults, before=None, check_from=None):
    """Find suspect lines in the node logs. A WATCHDOG line in a DEBUG SLEEP or kill window of that node is explained.
    A WATCHDOG line with rdbLoad in the main thread stack is a blocking RDB load (a full sync): the load serves events,
    but it does not reset the watchdog timer. It is counted apart, and the probes check the real stall. A WATCHDOG
    line with debugCommand in the main thread stack and computeDatasetDigest (DEBUG DIGEST), xorObjectDigest (DEBUG
    DIGEST-VALUE of the key diff) or replicationMMDigestCheck (DEBUG MM-DIGEST-CHECK) is a DEBUG command that only the
    harness sends, and it is explained. With 'check_from' (a time), it is explained only from that second on (the check
    phase after the load); without it, in all the run. A WATCHDOG line of another debugCommand is not explained.
    With 'before' (a time), a WATCHDOG line of an earlier second is counted apart: a stall of the setup."""
    res = {}
    for i, nn in enumerate(cl.names):
        path = os.path.join(cl.dirs[i], 'log')
        cnt = {p: 0 for p in LOG_PATTERNS}
        first = {p: [] for p in LOG_PATTERNS}
        explained = 0
        in_load = 0
        own_digest = 0
        early = 0
        wins = [(f['t'] - 2, f['end'] + 4) for f in faults if f['node'] == nn and stall_fault(f)]
        try:
            with open(path, errors='replace') as f:
                lines = f.read().splitlines()
        except OSError:
            res[nn] = {'error': 'no log'}
            continue
        lastts = None
        for li, ln in enumerate(lines):
            m2 = SIG_RE.search(ln)
            if m2:
                lastts = int(m2.group(1))
            m = TS_RE.search(ln)
            if m:
                try:
                    lastts = time.mktime(time.strptime(m.group(1), '%d %b %Y %H:%M:%S'))
                except ValueError:
                    pass
            for p in LOG_PATTERNS:
                if p in ln:
                    if p == 'WATCHDOG' and lastts and any(a <= lastts <= b for a, b in wins):
                        explained += 1
                        continue
                    if p == 'WATCHDOG' and before and lastts and lastts < int(before):
                        early += 1
                        continue
                    if p == 'WATCHDOG':
                        main = main_thread_stack(lines, li)
                        if 'rdbLoad' in main:
                            in_load += 1
                            continue
                        if harness_debug_stack(main) and (not check_from or (lastts and lastts >= int(check_from))):
                            own_digest += 1
                            continue
                    cnt[p] += 1
                    if len(first[p]) < 3:
                        first[p].append(ln[:300])
        res[nn] = {'counts': cnt, 'first': first, 'watchdog_explained_by_fault': explained, 'watchdog_in_rdb_load': in_load,
                   'watchdog_in_harness_digest': own_digest, 'watchdog_before': early,
                   'lines': len(lines)}
    return res


def error_tables(results):
    tot = collections.defaultdict(lambda: [0, ''])
    per = {}
    for nn, r in results.items():
        per[nn] = collections.defaultdict(lambda: [0, ''])
        for (name, cls, pre), (n, ex) in r['errs'].items():
            for d in (tot, per[nn]):
                e = d[(name, cls, pre)]
                e[0] += n
                e[1] = ex
    return tot, per


def render_text(S):
    L = []
    L.append('mmtorture summary  %s' % S['run_dir'])
    L.append('topology=%s nodes=%d duration=%ds workers/node=%d depth=%d seed=%d faults=%s' % (
        S['config']['topology'], S['config']['nodes'], S['config']['duration'], S['config']['workers'],
        S['config']['depth'], S['config']['seed'], S['config']['faults']))
    L.append('')
    L.append('build: %s   src: %s' % (S.get('git_sha'), S['config']['src']))
    L.append('RESULT: %s' % S['verdict'])
    L.append('')
    for name, c in S['checks'].items():
        L.append('  [%-4s] %-14s %s' % (c['status'], name, c['msg']))
    L.append('')
    L.append('Final dataset: %s' % S.get('final'))
    L.append('')
    L.append('Throughput per node (acked commands)')
    for nn, t in S['throughput'].items():
        L.append('  %s: %d cmds, %.0f cmds/s, batch RTT p50 %.1f ms p99 %.1f ms max %.1f ms, conn errors %d, unknown-outcome ops %d' % (
            nn, t['commands'], t['cmds_per_s'], t['lat_p50'], t['lat_p99'], t['lat_max'], t['conn_errors'], t['maybe_ops']))
    L.append('')
    L.append('Probe latency per node (PING / INFO multimaster, every 200 ms, slow threshold %d ms)' % S['config']['slow_ms'])
    for nn, p in S['probes'].items():
        L.append('  %s: n=%d  PING max %.1f p99 %.1f | INFO max %.1f p99 %.1f | slow=%d (unexplained %d) probe_errors=%d' % (
            nn, p['count'], p['ping_max'], p['ping_p99'], p['info_max'], p['info_p99'], p['slow_total'],
            p['slow_unexplained'], p['probe_errors']))
        for s in p['slow_samples'][:12]:
            L.append('      slow at %s  ping %.0f ms  info %.0f ms%s' % (s['time'], s['ping_ms'], s['info_ms'],
                                                                     '  (fault window)' if s['explained'] else ''))
    L.append('')
    if S['faults']:
        L.append('Faults')
        for f in S['faults']:
            L.append('  %s %s %-6s %s' % (now_str(f['t']), f['node'], f['kind'], f['detail']))
        L.append('')
    L.append('Convergence: %s' % S['convergence']['msg'])
    for nn, v in S['convergence']['last'].items():
        L.append('  %s: %s' % (nn, v))
    for nn, v in S['convergence'].get('mm_digest_check', {}).items():
        L.append('  %s: DEBUG MM-DIGEST-CHECK -> %s' % (nn, v))
    L.append('')
    L.append('Errors (unexpected first)')
    nexp = 0
    for e in S['errors']['table']:
        if e['cls'] == 'expected':
            nexp += 1
            if nexp > 12:
                continue
        L.append('  %-10s %-11s %-12s x%-8d %s' % (e['cls'], e['cmd'], fmt(e['prefix'], 40), e['count'], fmt(e['example'], 90)))
    L.append('  (%d expected error kinds in total, top 12 shown; full table in summary.json)' % nexp)
    L.append('  connection errors: %s' % S['errors']['conn'])
    L.append('')
    L.append('Per-command calls (total): ' + ', '.join('%s=%d' % (k, v) for k, v in sorted(S['calls'].items(), key=lambda x: -x[1])))
    L.append('')
    for x in S['model'].get('not_checked', [])[:20]:
        L.append('Model check: not checked: %s' % x)
    L.append('Model mismatches: %d' % len(S['model']['mismatches']))
    kl = S['model'].get('kill_losses')
    if kl and kl['tokens']:
        L.append('  lost acked tokens: %d (in the %.1f s before a kill -9 of their node: %d, not explained: %d, shared members: %d)' % (
            kl['tokens'], kl['window_s'], kl['explained'], kl['unexplained'], kl['unattributed']))
        for k in kl['per_kill']:
            L.append('    kill -9 of %s at %s: %d tokens sent %.3f to %.3f s before it' % (
                k['node'], k['kill'], k['tokens'], k['oldest_s'], k['newest_s']))
        for x in kl['unexplained_samples']:
            L.append('    not explained: %s' % x)
    for m in S['model']['mismatches'][:40]:
        L.append('  %s node %s [%s]%s expected=%s got=%s delta=%s' % (m['key'], m['node'], m['kind'],
                                                                      '' if m['hard'] else ' (soft)', m['expected'], m['got'], m['delta']))
    L.append('')
    d = S['diff']
    L.append('Divergence table: total keys %d, differing %d (only on some nodes: %d, transient resolved: %d, HLL cache-header only: %d); keys/node %s' % (
        d['total_keys'], d['diff_count'], d['only_on_some_nodes'], d['transient_resolved'], d['hll_cache_only'], d['keys_per_node']))
    for e in d['diffs'][:30]:
        L.append('  KEY %s' % e['key'])
        for nn, v in e['nodes'].items():
            L.append('     %s: type=%s pttl=%s digest=%s value=%s' % (nn, v['type'], v['pttl'], v['digest'], fmt(v.get('value'), 160)))
        if 'hint' in e:
            L.append('     hint: %s' % fmt(e['hint'], 300))
    L.append('')
    L.append('Logs')
    for nn, v in S['logs'].items():
        if 'counts' in v:
            L.append('  %s: %s (watchdog explained by fault: %d, in an RDB load: %d, in a harness DEBUG command, info: %d)' % (
                nn, v['counts'], v['watchdog_explained_by_fault'], v['watchdog_in_rdb_load'],
                v['watchdog_in_harness_digest']))
            for p, ls in v['first'].items():
                for ln in ls:
                    L.append('      [%s] %s' % (p, ln))
    return '\n'.join(L) + '\n'


BENCH_PRE = 'bench:'
HFLOATS = ['0.5', '-0.25', '1', '-0.5', '0.25', '1.5', '-0.75']
M64 = 0xFFFFFFFFFFFFFFFF
HLL_REGS = 16384
GEO_LAT_MIN, GEO_LAT_MAX = -85.05112878, 85.05112878


def murmur64a(data, seed=0xadc83b19):
    """Return MurmurHash64A of the bytes, as the HyperLogLog of the server computes it (little-endian path)."""
    m = 0xc6a4a7935bd1e995
    n = len(data)
    h = (seed ^ (n * m)) & M64
    nb = n - (n & 7)
    for i in range(0, nb, 8):
        k = (int.from_bytes(data[i:i + 8], 'little') * m) & M64
        k ^= k >> 47
        k = (k * m) & M64
        h = ((h ^ k) * m) & M64
    if n & 7:
        h = ((h ^ int.from_bytes(data[nb:], 'little')) * m) & M64
    h ^= h >> 47
    h = (h * m) & M64
    return h ^ (h >> 47)


def hll_pat(ele):
    """Return the register index and the count of an element, as hllPatLen() of the server."""
    h = murmur64a(ele.encode('latin-1'))
    idx = h & (HLL_REGS - 1)
    h = (h >> 14) | (1 << 50)
    return idx, (h & -h).bit_length()


def hll_decode(raw):
    """Return the 16384 registers of a dense or sparse HyperLogLog string, or None if the string is not one."""
    b = raw.encode('latin-1')
    if len(b) < 16 or b[:4] != b'HYLL' or b[4] not in (0, 1):
        return None
    p = b[16:]
    regs = bytearray(HLL_REGS)
    if b[4] == 0:
        if len(p) < HLL_REGS * 6 // 8:
            return None
        p += b'\0'
        for i in range(HLL_REGS):
            byte, fb = (i * 6) >> 3, (i * 6) & 7
            regs[i] = ((p[byte] >> fb) | (p[byte + 1] << (8 - fb))) & 63
        return regs
    idx = i = 0
    while i < len(p):
        c = p[i]
        if c & 0xc0 == 0:
            idx += (c & 0x3f) + 1
            i += 1
        elif c & 0xc0 == 0x40:
            if i + 1 >= len(p):
                return None
            idx += (((c & 0x3f) << 8) | p[i + 1]) + 1
            i += 2
        else:
            n = (c & 3) + 1
            if idx + n > HLL_REGS:
                return None
            regs[idx:idx + n] = bytes([((c >> 2) & 0x1f) + 1]) * n
            idx += n
            i += 1
    return regs if idx == HLL_REGS else None


def spread32(v):
    v &= 0xFFFFFFFF
    v = (v | (v << 16)) & 0x0000FFFF0000FFFF
    v = (v | (v << 8)) & 0x00FF00FF00FF00FF
    v = (v | (v << 4)) & 0x0F0F0F0F0F0F0F0F
    v = (v | (v << 2)) & 0x3333333333333333
    return (v | (v << 1)) & 0x5555555555555555


def geo_score(lon, lat):
    """Return the 52-bit geohash score that GEOADD stores for a longitude and a latitude."""
    la = (lat - GEO_LAT_MIN) / (GEO_LAT_MAX - GEO_LAT_MIN) * (1 << 26)
    lo = (lon - (-180.0)) / (180.0 - (-180.0)) * (1 << 26)
    return spread32(int(la)) | (spread32(int(lo)) << 1)


class BModel:
    """The effect of the acknowledged writes of the bench, for the integrity check. A write with a lost reply is a
    'maybe' write: the check accepts the state with it and the state without it."""

    def __init__(self):
        self.reg = {}
        self.regm = {}
        self.num = {}
        self.toks = {}
        self.rm = {}
        self.mpop = collections.Counter()
        self.order = {}
        self.ids = {}
        self.hll = {}
        self.notes = collections.Counter()

    def put(self, elem, meta, val):
        cid, seq, ts, ta, acked = meta
        if not acked:
            self.regm.setdefault(elem, set()).add(val)
            return
        d = self.reg.setdefault(elem, {})
        cur = d.get(cid)
        if cur is None or seq > cur[0]:
            d[cid] = (seq, ts, ta, val)

    def add(self, elem, d, acked):
        e = self.num.setdefault(elem, [0, 0, 0, 0])
        if acked:
            e[0] += d
            e[3] += 1
        elif d > 0:
            e[1] += d
        else:
            e[2] += d

    def tok(self, key, t, acked):
        self.toks.setdefault(key, [set(), set()])[0 if acked else 1].add(t)

    def remove(self, key, x, acked):
        self.rm.setdefault(key, [set(), set()])[0 if acked else 1].add(x)

    def seq(self, key, cid, end, t):
        self.order.setdefault((key, cid), []).append((end, t))

    def hll_add(self, key, ele, acked):
        idx, cnt = hll_pat(ele)
        d = self.hll.setdefault(key, [{}, {}])[0 if acked else 1]
        if d.get(idx, 0) < cnt:
            d[idx] = cnt

    def merge(self, o):
        for e, d in o.reg.items():
            self.reg.setdefault(e, {}).update(d)
        for e, s in o.regm.items():
            self.regm.setdefault(e, set()).update(s)
        for e, v in o.num.items():
            x = self.num.setdefault(e, [0, 0, 0, 0])
            for i in range(4):
                x[i] += v[i]
        for d, od in ((self.toks, o.toks), (self.rm, o.rm)):
            for k, v in od.items():
                x = d.setdefault(k, [set(), set()])
                x[0] |= v[0]
                x[1] |= v[1]
        self.mpop.update(o.mpop)
        self.order.update(o.order)
        for k, v in o.ids.items():
            self.ids.setdefault(k, {}).update(v)
        for k, v in o.hll.items():
            x = self.hll.setdefault(k, [{}, {}])
            for j in (0, 1):
                xd = x[j]
                for idx, c in v[j].items():
                    if xd.get(idx, 0) < c:
                        xd[idx] = c
        self.notes.update(o.notes)

    def keys(self):
        """Return the sorted names of all keys that a write named."""
        ks = {e[0] for e in self.reg} | {e[0] for e in self.regm} | {e[0] for e in self.num}
        ks |= set(self.toks) | set(self.rm) | set(self.ids) | set(self.hll) | set(self.mpop)
        return sorted(ks)

    def candidates(self):
        """Return {element: set of values that the final state can have}. A write is a candidate if no acknowledged
        write of the same node to the same element is surely newer: a later write on the same connection, or a write
        that the node got after it acknowledged this one (the clock of one node only goes up). A maybe write is always
        a candidate, and an element with only maybe writes can also be absent."""
        out = {}
        for e, d in self.reg.items():
            items = list(d.items())
            c = set()
            for cid, (seq, ts, ta, val) in items:
                if not any(c2[0] == cid[0] and c2 != cid and r2[1] > ta for c2, r2 in items):
                    c.add(val)
            out[e] = c
        for e, vals in self.regm.items():
            s = out.setdefault(e, set())
            if e not in self.reg:
                s.add(None)
            s.update(vals)
        return out

    def num_specs(self, must=True, mod=0):
        """Return {element: (expected, low, high, must exist, modulus)} of the counter elements."""
        return {e: (v[0], v[0] + v[2], v[0] + v[1], must and v[3] > 0, mod) for e, v in self.num.items()}


def flat_name(x):
    """Return the parts of a key or element name as strings, without empty parts."""
    if isinstance(x, (tuple, list)):
        return [p for y in x for p in flat_name(y)]
    return [str(x)] if x != '' else []


class Probs:
    """The problems that the integrity check found on one node: a count and a few examples of each kind."""

    def __init__(self):
        self.n = collections.Counter()
        self.ex = collections.defaultdict(list)

    def add(self, kind, where, msg, count=1):
        self.n[kind] += count
        if len(self.ex[kind]) < 5:
            self.ex[kind].append('%s: %s' % (' '.join(flat_name(where)), msg))


def show_vals(c):
    v = sorted(('(absent)' if x is None else fmt(x, 30)) for x in c)
    return '{%s%s}' % (', '.join(v[:4]), ', ...%d more' % (len(v) - 4) if len(v) > 4 else '')


def reg_cmp(P, e, got, c):
    """Compare a last-write-wins element with its candidate values."""
    if got is None:
        if None not in c:
            P.add('missing', e, 'absent; the last writes set %s' % show_vals(c))
        return
    if got in c:
        return
    if not c - {None}:
        P.add('unexpected', e, '%s is present; the last writes removed it' % fmt(got, 40))
    else:
        P.add('wrong', e, 'got %s; the last writes set %s' % (fmt(got, 40), show_vals(c)))


def num_cmp(P, e, got, s):
    """Compare a counter element with the sum of the acknowledged increments (a range with maybe writes)."""
    exp, lo, hi, must, mod = s
    want = str(exp) if lo == hi else '%d..%d' % (lo, hi)
    if got is None:
        if not mod:
            if must:
                P.add('missing', e, 'absent; expected %s' % want)
            return
        got = 0
    ok = (got - lo) % mod <= hi - lo if mod else lo - 1e-9 <= got <= hi + 1e-9
    if not ok:
        P.add('wrong', e, 'got %s; expected %s%s' % (got, want, ' modulo %d' % mod if mod else ''))


def elem_check(P, snap, cands, nums):
    """Check a snapshot {key: {element: value}} against last-write-wins elements and counter elements."""
    seen = set()
    for k, fm in snap.items():
        if isinstance(fm, RErr):
            P.add('wrong', k, 'read error: %s' % fm)
            continue
        for f, v in fm.items():
            e = (k, f)
            seen.add(e)
            if e in nums:
                num_cmp(P, e, v, nums[e])
            elif e in cands:
                reg_cmp(P, e, v, cands[e])
            else:
                P.add('unexpected', e, 'never written: %s' % fmt(v, 40))
    for e, c in cands.items():
        if e not in seen and not isinstance(snap.get(e[0]), RErr):
            reg_cmp(P, e, None, c)
    for e, s in nums.items():
        if e not in seen and not isinstance(snap.get(e[0]), RErr):
            num_cmp(P, e, None, s)


def order_check(P, k, pos, seqs):
    """Each connection pushed its tail tokens in order and its head tokens in reverse order: the remaining tokens of
    one connection must keep this order."""
    for cid, seq in seqs:
        last_r, last_l = -1, None
        for end, t in seq:
            p = pos.get(t)
            if p is None:
                continue
            if end == 'R':
                if p <= last_r:
                    P.add('order', k, 'token %s of connection %s is before an older tail token' % (t, '.'.join(map(str, cid))))
                last_r = p
            else:
                if last_l is not None and p >= last_l:
                    P.add('order', k, 'token %s of connection %s is after an older head token' % (t, '.'.join(map(str, cid))))
                last_l = p


def bulk_get(c, keys):
    """Return {key: value} for string keys. A key that SCAN found and GET does not give has another type."""
    out = {}
    for s in range(0, len(keys), 500):
        ch = keys[s:s + 500]
        r = c.cmd('MGET', *ch)
        if not isinstance(r, list):
            r = [RErr('MGET replied %s' % fmt(r, 80))] * len(ch)
        for k, v in zip(ch, r):
            out[k] = RErr('WRONGTYPE the key is not a string') if v is None else v
    return out


def piped(c, keys, mk):
    """Return {key: reply} of one read command for each key, in pipelines of 200."""
    out = {}
    for s in range(0, len(keys), 200):
        ch = keys[s:s + 200]
        for k, r in zip(ch, c.pipe([mk(k) for k in ch])):
            out[k] = r
    return out


class BOp:
    __slots__ = ('name', 'cmd', 'rec', 'probe', 'rm')

    def __init__(self, name, cmd, rec, probe=None, rm=None):
        self.name = name
        self.cmd = cmd
        self.rec = rec
        self.probe = probe
        self.rm = rm


class BType:
    """One data type of the bench: the write mix, the visibility probe, the read of a node and the integrity check.
    The keys are 'bench:<type>:<n>'. A token is unique in the run: '<node><client>.<n>', with 'P' for a probe."""
    name = ''
    mix = ()
    umix = None
    vis = True
    need = None

    def __init__(self, bc, node, client, seed):
        self.r = random.Random(seed)
        self.bc = bc
        self.node = node
        self.W = bc['nodes'] * bc['clients']
        self.w = node * bc['clients'] + client
        self.nk = bc['keys']
        self.nf = bc['fields']
        self.nc = max(1, self.nf // 4)
        self.n = 0
        self.pn = 0
        self.tag = '%s%d' % (chr(ord('a') + node), client)
        self.unique = bc.get('unique', False)
        mix = bc['mix'][self.name]
        self.ops = [o for o, w in mix if w > 0]
        self.wts = [w for _, w in mix if w > 0]
        self.sample = bc['vis_sample'] if self.vis else 0

    def key(self):
        return '%s%s:%d' % (BENCH_PRE, self.name, self.r.randrange(self.nk))

    def tok(self, probe=False):
        self.n += 1
        return '%s%s.%d' % (self.tag, 'P' if probe else '', self.n)

    def puniq(self):
        self.pn += 1
        return self.pn * self.W + self.w

    def uniq(self):
        self.n += 1
        return self.n * self.W + self.w

    def next(self):
        name = self.ops[0] if len(self.ops) == 1 else self.r.choices(self.ops, self.wts)[0]
        probe = self.sample > 0 and self.r.random() < self.sample
        return self.make_u(name, probe) if self.unique else self.make(name, probe)

    def make(self, name, probe):
        raise NotImplementedError

    def make_u(self, name, probe):
        """A write of the --unique mode: it adds a new element that no other write changes. A probe follows the
        element of the write itself."""
        return self.make(name, probe)

    @classmethod
    def mix_for(cls, unique):
        return cls.umix if unique and cls.umix is not None else cls.mix

    @classmethod
    def prepare(cls, m, bc):
        return {'cands': m.candidates(), 'nums': m.num_specs()}

    @classmethod
    def check(cls, P, m, prep, snap):
        elem_check(P, snap, prep['cands'], prep['nums'])

    @classmethod
    def size(cls, snap):
        return sum(len(v) for v in snap.values() if isinstance(v, (dict, list)))


class TString(BType):
    name = 'string'
    mix = (('SET', 80), ('MSET', 10), ('DEL', 10))
    umix = (('SET', 100),)

    def make_u(self, name, probe):
        t = self.tok(probe)
        k = '%s%s:u:%s' % (BENCH_PRE, self.name, t)
        return BOp('SET', ['SET', k, t], lambda m, rep, mt: m.put((k, ''), mt, t),
                   (lambda rep: (['GET', k], ('eq', t), t)) if probe else None)

    def make(self, name, probe):
        if probe:
            t = self.tok(True)
            k = '%s%s:p:%s' % (BENCH_PRE, self.name, t)
            return BOp('SET', ['SET', k, t], lambda m, rep, mt: m.put((k, ''), mt, t),
                       lambda rep: (['GET', k], ('eq', t), t))
        if name == 'SET':
            k, t = self.key(), self.tok()
            return BOp(name, ['SET', k, t], lambda m, rep, mt: m.put((k, ''), mt, t))
        if name == 'MSET':
            ks = sorted({self.key() for _ in range(2)})
            t = self.tok()
            kv = [(k, '%s/%d' % (t, j)) for j, k in enumerate(ks)]

            def rec(m, rep, mt):
                for k, v in kv:
                    m.put((k, ''), mt, v)
            return BOp(name, ['MSET'] + [x for p in kv for x in p], rec)
        k = self.key()
        return BOp(name, ['DEL', k], lambda m, rep, mt: m.put((k, ''), mt, None))

    @classmethod
    def read(cls, c, keys):
        return {k: (v if isinstance(v, RErr) else {'': v}) for k, v in bulk_get(c, keys).items()}

    @classmethod
    def size(cls, snap):
        return len(snap)


class TCounter(BType):
    name = 'counter'
    mix = (('INCR', 40), ('INCRBY', 30), ('DECR', 10), ('DECRBY', 20))
    vis = False

    def make(self, name, probe):
        k, d = self.key(), self.r.randint(1, 9)
        cmd, delta = {'INCR': (['INCR', k], 1), 'INCRBY': (['INCRBY', k, d], d), 'DECR': (['DECR', k], -1),
                      'DECRBY': (['DECRBY', k, d], -d), 'INCREX': (['INCREX', k], 1),
                      'INCREX.BYINT': (['INCREX', k, 'BYINT', d - 4], d - 4)}[name]
        return BOp(name, cmd, lambda m, rep, mt: m.add((k, ''), delta, mt[4]))

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k, v in bulk_get(c, keys).items():
            try:
                out[k] = v if isinstance(v, RErr) else {'': int(v)}
            except ValueError:
                out[k] = RErr('not an integer: %s' % fmt(v, 30))
        return out

    @classmethod
    def size(cls, snap):
        return len(snap)


class TIncrex(TCounter):
    name = 'increx'
    mix = (('INCREX.BYINT', 70), ('INCREX', 30))
    need = 'INCREX'


class THash(BType):
    name = 'hash'
    mix = (('HSET', 55), ('HINCRBY', 25), ('HDEL', 20))
    umix = (('HSET', 25), ('HSETNX', 25), ('HINCRBY', 25), ('HINCRBYFLOAT', 25))

    def make_u(self, name, probe):
        k, t = self.key(), self.tok(probe)
        f = 'u:' + t
        if name == 'HINCRBY':
            v = str(self.r.randint(1, 9))
        elif name == 'HINCRBYFLOAT':
            v = self.r.choice(HFLOATS)
        else:
            v = t
        return BOp(name, [name, k, f, v], lambda m, rep, mt: m.put((k, f), mt, v),
                   (lambda rep: (['HGET', k, f], ('eq', v), t)) if probe else None)

    def make(self, name, probe):
        k = self.key()
        if probe:
            t = self.tok(True)
            f = 'p:' + t
            return BOp('HSET', ['HSET', k, f, t], lambda m, rep, mt: m.put((k, f), mt, t),
                       lambda rep: (['HGET', k, f], ('eq', t), t))
        if name == 'HINCRBY':
            f, d = 'n%d' % self.r.randrange(self.nc), self.r.randint(-3, 5)
            return BOp(name, ['HINCRBY', k, f, d], lambda m, rep, mt: m.add((k, f), d, mt[4]))
        f = 'f%d' % self.r.randrange(self.nf)
        if name == 'HSET':
            t = self.tok()
            return BOp(name, ['HSET', k, f, t], lambda m, rep, mt: m.put((k, f), mt, t))
        return BOp(name, ['HDEL', k, f], lambda m, rep, mt: m.put((k, f), mt, None))

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k, r in piped(c, keys, lambda k: ['HGETALL', k]).items():
            if isinstance(r, RErr):
                out[k] = r
                continue
            h = {}
            for j in range(0, len(r), 2):
                f, v = r[j], r[j + 1]
                if f.startswith('n'):
                    try:
                        v = int(v)
                    except ValueError:
                        pass
                h[f] = v
            out[k] = h
        return out


class TSet(BType):
    name = 'set'
    mix = (('SADD', 70), ('SREM', 30))
    umix = (('SADD', 100),)

    def make_u(self, name, probe):
        k, t = self.key(), self.tok(probe)
        x = 'u:' + t
        return BOp(name, ['SADD', k, x], lambda m, rep, mt: m.put((k, x), mt, True),
                   (lambda rep: (['SISMEMBER', k, x], ('eq', 1), t)) if probe else None)

    def make(self, name, probe):
        k = self.key()
        if probe:
            t = 'p:' + self.tok(True)
            return BOp('SADD', ['SADD', k, t], lambda m, rep, mt: m.put((k, t), mt, True),
                       lambda rep: (['SISMEMBER', k, t], ('eq', 1), t))
        ms = sorted({'m%d' % self.r.randrange(self.nf) for _ in range(self.r.randint(1, 2))})
        val = True if name == 'SADD' else None

        def rec(m, rep, mt):
            for x in ms:
                m.put((k, x), mt, val)
        return BOp(name, [name, k] + ms, rec)

    @classmethod
    def read(cls, c, keys):
        return {k: (r if isinstance(r, RErr) else {x: True for x in r})
                for k, r in piped(c, keys, lambda k: ['SMEMBERS', k]).items()}


class TZset(BType):
    name = 'zset'
    mix = (('ZADD', 55), ('ZINCRBY', 25), ('ZREM', 20))
    umix = (('ZADD', 50), ('ZINCRBY', 50))

    def make_u(self, name, probe):
        k, t = self.key(), self.tok(probe)
        x = 'u:' + t
        s = self.r.randint(1, 1000) if name == 'ZINCRBY' else self.r.randint(1, 1000000)
        cmd = ['ZINCRBY', k, s, x] if name == 'ZINCRBY' else ['ZADD', k, s, x]
        return BOp(name, cmd, lambda m, rep, mt: m.put((k, x), mt, float(s)),
                   (lambda rep: (['ZSCORE', k, x], ('found',), t)) if probe else None)

    def make(self, name, probe):
        k = self.key()
        if probe:
            t = 'p:' + self.tok(True)
            u = self.puniq()
            return BOp('ZADD', ['ZADD', k, u, t], lambda m, rep, mt: m.put((k, t), mt, float(u)),
                       lambda rep: (['ZSCORE', k, t], ('found',), t))
        if name == 'ZINCRBY':
            x, d = 'c%d' % self.r.randrange(self.nc), self.r.randint(-3, 5)
            return BOp(name, ['ZINCRBY', k, d, x], lambda m, rep, mt: m.add((k, x), d, mt[4]))
        x = 'm%d' % self.r.randrange(self.nf)
        if name == 'ZADD':
            self.n += 1
            u = self.n * self.W + self.w
            return BOp(name, ['ZADD', k, u, x], lambda m, rep, mt: m.put((k, x), mt, float(u)))
        return BOp(name, ['ZREM', k, x], lambda m, rep, mt: m.put((k, x), mt, None))

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k, r in piped(c, keys, lambda k: ['ZRANGE', k, 0, -1, 'WITHSCORES']).items():
            out[k] = r if isinstance(r, RErr) else {r[j]: float(r[j + 1]) for j in range(0, len(r), 2)}
        return out


class TGeo(BType):
    name = 'geo'
    mix = (('GEOADD', 80), ('ZREM', 20))
    umix = (('GEOADD', 100),)

    def make_u(self, name, probe):
        k, t = self.key(), self.tok(probe)
        x = 'u:' + t
        lon, lat = '%.6f' % self.r.uniform(-179.9, 179.9), '%.6f' % self.r.uniform(-84.9, 84.9)
        sc = geo_score(float(lon), float(lat))
        return BOp(name, ['GEOADD', k, lon, lat, x], lambda m, rep, mt: m.put((k, x), mt, sc),
                   (lambda rep: (['ZSCORE', k, x], ('found',), t)) if probe else None)

    def make(self, name, probe):
        k = self.key()
        if name == 'ZREM' and not probe:
            x = 'm%d' % self.r.randrange(self.nf)
            return BOp(name, ['ZREM', k, x], lambda m, rep, mt: m.put((k, x), mt, None))
        lon, lat = '%.6f' % self.r.uniform(-179.9, 179.9), '%.6f' % self.r.uniform(-84.9, 84.9)
        sc = geo_score(float(lon), float(lat))
        if probe:
            t = 'p:' + self.tok(True)
            return BOp('GEOADD', ['GEOADD', k, lon, lat, t], lambda m, rep, mt: m.put((k, t), mt, sc),
                       lambda rep: (['ZSCORE', k, t], ('found',), t))
        x = 'm%d' % self.r.randrange(self.nf)
        return BOp(name, ['GEOADD', k, lon, lat, x], lambda m, rep, mt: m.put((k, x), mt, sc))

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k, r in piped(c, keys, lambda k: ['ZRANGE', k, 0, -1, 'WITHSCORES']).items():
            out[k] = r if isinstance(r, RErr) else {r[j]: int(float(r[j + 1])) for j in range(0, len(r), 2)}
        return out


class TPathHash(BType):
    name = 'pathhash'
    mix = (('PHSET', 75), ('PHDEL', 25))
    umix = (('PHSET', 100),)
    need = 'PHSET'

    def make_u(self, name, probe):
        k, t = self.key(), self.tok(probe)
        p, f = PATHS[self.n % len(PATHS)], 'u:' + t
        return BOp(name, ['PHSET', k, p, 'FIELDS', 1, f, t], lambda m, rep, mt: m.put((k, (p, f)), mt, t),
                   (lambda rep: (['PHGET', k, p, f], ('eq', [t]), t)) if probe else None)

    def make(self, name, probe):
        k = self.key()
        if probe:
            t = self.tok(True)
            f = 'p:' + t
            return BOp('PHSET', ['PHSET', k, '/probe', 'FIELDS', 1, f, t],
                       lambda m, rep, mt: m.put((k, ('/probe', f)), mt, t),
                       lambda rep: (['PHGET', k, '/probe', f], ('eq', [t]), t))
        j = self.r.randrange(self.nf)
        p, f = PATHS[j % len(PATHS)], 'f%d' % (j // len(PATHS))
        if name == 'PHSET':
            t = self.tok()
            return BOp(name, ['PHSET', k, p, 'FIELDS', 1, f, t], lambda m, rep, mt: m.put((k, (p, f)), mt, t))
        return BOp(name, ['PHDEL', k, p, f], lambda m, rep, mt: m.put((k, (p, f)), mt, None))

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k in keys:
            try:
                out[k] = {(p, f): v for p, f, v in path_items(c, k)}
            except (TypeError, IndexError) as e:
                out[k] = RErr('read error %s' % e)
        return out


class TBitmap(BType):
    name = 'bitmap'
    mix = (('SETBIT.1', 80), ('SETBIT.0', 20))
    umix = (('SETBIT.1', 100),)

    def make_u(self, name, probe):
        k, off = self.key(), self.uniq()
        return BOp(name, ['SETBIT', k, off, 1], lambda m, rep, mt: m.put((k, off), mt, True),
                   (lambda rep: (['GETBIT', k, off], ('eq', 1), str(off))) if probe else None)

    def make(self, name, probe):
        k = self.key()
        if probe:
            off = self.nf + self.puniq()
            return BOp('SETBIT.1', ['SETBIT', k, off, 1], lambda m, rep, mt: m.put((k, off), mt, True),
                       lambda rep: (['GETBIT', k, off], ('eq', 1), str(off)))
        off = self.r.randrange(self.nf)
        val = True if name == 'SETBIT.1' else None
        return BOp(name, ['SETBIT', k, off, 1 if val else 0], lambda m, rep, mt: m.put((k, off), mt, val))

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k, v in bulk_get(c, keys).items():
            if isinstance(v, RErr):
                out[k] = v
                continue
            bits = {}
            for i, ch in enumerate(v.encode('latin-1')):
                if ch:
                    for j in range(8):
                        if ch & (0x80 >> j):
                            bits[i * 8 + j] = True
            out[k] = bits
        return out


class TBitfield(BType):
    """Multi-key mode: u16 slots. --unique mode: u8 slots, as the external load tool."""
    name = 'bitfield'
    mix = (('BITFIELD.INCRBY', 65), ('BITFIELD.SET', 35))
    umix = (('BITFIELD.SET', 50), ('BITFIELD.INCRBY', 50))
    width = 16

    def make_u(self, name, probe):
        k, slot = self.key(), self.uniq()
        sub, v = ('INCRBY', self.r.randint(1, 200)) if name == 'BITFIELD.INCRBY' else ('SET', self.r.randint(1, 255))
        return BOp(name, ['BITFIELD', k, sub, 'u8', '#%d' % slot, v], lambda m, rep, mt: m.put((k, slot), mt, v),
                   (lambda rep: (['BITFIELD_RO', k, 'GET', 'u8', '#%d' % slot], ('eq', [v]), str(slot)))
                   if probe else None)

    def make(self, name, probe):
        k = self.key()
        if probe:
            u = self.puniq()
            slot, v = 2 * self.nf + u, 1 + u % 65535
            return BOp('BITFIELD.SET', ['BITFIELD', k, 'SET', 'u16', '#%d' % slot, v],
                       lambda m, rep, mt: m.put((k, slot), mt, v),
                       lambda rep: (['BITFIELD_RO', k, 'GET', 'u16', '#%d' % slot], ('eq', [v]), str(slot)))
        if name == 'BITFIELD.INCRBY':
            slot, d = self.r.randrange(self.nf), self.r.randint(-300, 600)
            return BOp(name, ['BITFIELD', k, 'INCRBY', 'u16', '#%d' % slot, d],
                       lambda m, rep, mt: m.add((k, slot), d, mt[4]))
        slot, v = self.nf + self.r.randrange(self.nf), self.r.randint(1, 65535)
        return BOp(name, ['BITFIELD', k, 'SET', 'u16', '#%d' % slot, v], lambda m, rep, mt: m.put((k, slot), mt, v))

    @classmethod
    def prepare(cls, m, bc):
        return {'cands': m.candidates(), 'nums': m.num_specs(must=False, mod=65536)}

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k, v in bulk_get(c, keys).items():
            if isinstance(v, RErr):
                out[k] = v
                continue
            b = v.encode('latin-1')
            if cls.width == 8:
                out[k] = {i: x for i, x in enumerate(b) if x}
                continue
            if len(b) & 1:
                b += b'\0'
            out[k] = {i: (b[2 * i] << 8) | b[2 * i + 1] for i in range(len(b) // 2) if b[2 * i] or b[2 * i + 1]}
        return out


class THll(BType):
    name = 'hll'
    mix = (('PFADD', 100),)
    vis = False

    def make_u(self, name, probe):
        k = self.key()
        es = [self.tok() for _ in range(self.r.randint(1, 3))]

        def rec(m, rep, mt):
            for e in es:
                m.hll_add(k, e, mt[4])
        return BOp(name, ['PFADD', k] + es, rec)

    def make(self, name, probe):
        k = self.key()
        es = [self.tok() if self.r.random() < 0.5 else 'e%d' % self.r.randrange(self.nf * 16)
              for _ in range(self.r.randint(1, 3))]

        def rec(m, rep, mt):
            for e in es:
                m.hll_add(k, e, mt[4])
        return BOp(name, ['PFADD', k] + es, rec)

    @classmethod
    def prepare(cls, m, bc):
        return {}

    @classmethod
    def read(cls, c, keys):
        return bulk_get(c, keys)

    @classmethod
    def check(cls, P, m, prep, snap):
        for k in sorted(set(snap) | set(m.hll)):
            raw = snap.get(k)
            lo, mx = m.hll.get(k, [{}, {}])
            if isinstance(raw, RErr):
                P.add('wrong', k, 'read error: %s' % raw)
                continue
            if raw is None:
                if lo:
                    P.add('missing', k, 'key absent')
                continue
            if k not in m.hll:
                P.add('unexpected', k, 'key never written')
                continue
            regs = hll_decode(raw)
            if regs is None:
                P.add('wrong', k, 'not a valid HyperLogLog (%d bytes)' % len(raw))
                continue
            low = high = 0
            for idx in range(HLL_REGS):
                v = regs[idx]
                lv = lo.get(idx, 0)
                if v < lv:
                    low += 1
                elif v > lv and v > mx.get(idx, 0):
                    high += 1
            if low:
                P.add('missing', k, '%d registers are lower than the acknowledged elements give' % low, low)
            if high:
                P.add('unexpected', k, '%d registers are higher than the written elements give' % high, high)

    @classmethod
    def size(cls, snap):
        return sum(1 for v in snap.values() if not isinstance(v, RErr))


class TList(BType):
    name = 'list'
    mix = (('RPUSH', 35), ('LPUSH', 25), ('LPOP', 20), ('RPOP', 20))
    umix = (('RPUSH', 60), ('LPUSH', 40))

    def make(self, name, probe):
        k = self.key()
        if name in ('LPOP', 'RPOP') and not probe:
            def rec(m, rep, mt):
                if not mt[4]:
                    m.mpop[k] += 1
                elif rep is not None:
                    m.remove(k, rep, True)
            return BOp(name, [name, k], rec, rm=lambda rep: rep if isinstance(rep, str) and 'P.' in rep else None)
        if probe:
            name = 'RPUSH' if name in ('LPOP', 'RPOP') else name
            ts = [self.tok(True)]
        else:
            ts = [self.tok() for _ in range(self.r.randint(1, 2))]
        end = 'R' if name == 'RPUSH' else 'L'

        def rec(m, rep, mt):
            for t in ts:
                m.tok(k, t, mt[4])
                if mt[4]:
                    m.seq(k, mt[0], end, t)
        return BOp(name, [name, k] + ts, rec, (lambda rep: (['LPOS', k, ts[0]], ('found',), ts[0])) if probe else None)

    @classmethod
    def prepare(cls, m, bc):
        seqs = collections.defaultdict(list)
        for (k, cid), s in m.order.items():
            seqs[k].append((cid, s))
        return {'seqs': seqs}

    @classmethod
    def read(cls, c, keys):
        return piped(c, keys, lambda k: ['LRANGE', k, 0, -1])

    @classmethod
    def check(cls, P, m, prep, snap):
        for k in sorted(set(snap) | set(m.toks)):
            got = snap.get(k, [])
            if isinstance(got, RErr):
                P.add('wrong', k, 'read error: %s' % got)
                continue
            acked, maybe = m.toks.get(k, [set(), set()])
            popped = m.rm.get(k, [set(), set()])[0]
            cnt = collections.Counter(got)
            dup = sum(v - 1 for v in cnt.values() if v > 1)
            if dup:
                P.add('duplicate', k, '%d tokens more than once, e.g. %s' % (dup, [t for t, v in cnt.items() if v > 1][:3]), dup)
            s = set(cnt)
            extra = s - acked - maybe
            if extra:
                P.add('unexpected', k, '%d tokens never pushed, e.g. %s' % (len(extra), sorted(extra)[:3]), len(extra))
            back = s & popped
            if back:
                P.add('unexpected', k, '%d popped tokens are present, e.g. %s' % (len(back), sorted(back)[:3]), len(back))
            miss = acked - popped - s
            if len(miss) > m.mpop.get(k, 0):
                P.add('missing', k, '%d acknowledged tokens absent (%d pops with a lost reply), e.g. %s' % (
                    len(miss), m.mpop.get(k, 0), sorted(miss)[:3]), len(miss) - m.mpop.get(k, 0))
            order_check(P, k, {t: i for i, t in enumerate(got)}, prep['seqs'].get(k, []))


class TStream(BType):
    name = 'stream'
    mix = (('XADD', 90), ('XDEL', 10))
    umix = (('XADD', 100),)

    def __init__(self, *a):
        super().__init__(*a)
        self.own = collections.defaultdict(list)

    def make(self, name, probe):
        k = self.key()
        if name == 'XDEL' and not probe and self.own[k]:
            ids = self.own[k]
            i = ids.pop(self.r.randrange(len(ids)))

            def rec(m, rep, mt):
                m.remove(k, i, mt[4])
                if mt[4] and rep != 1:
                    m.notes['XDEL of an own entry deleted %s entries' % rep] += 1
            return BOp(name, ['XDEL', k, i], rec)
        t = self.tok(probe)

        def rec(m, rep, mt):
            if not mt[4]:
                m.tok(k, t, False)
                return
            m.ids.setdefault(k, {})[rep] = t
            if not probe:
                self.own[k].append(rep)
        return BOp('XADD', ['XADD', k, '*', 't', t], rec,
                   (lambda rep: (['XRANGE', k, rep, rep], ('found',), t)) if probe else None)

    @classmethod
    def prepare(cls, m, bc):
        return {}

    @classmethod
    def read(cls, c, keys):
        out = {}
        for k in keys:
            ents, last = [], '-'
            while True:
                part = c.cmd('XRANGE', k, last, '+', 'COUNT', 5000)
                if isinstance(part, RErr):
                    ents = part
                    break
                ents += [(e[0], e[1][1] if len(e[1]) == 2 and e[1][0] == 't' else repr(e[1])) for e in part]
                if len(part) < 5000:
                    break
                last = '(' + part[-1][0]
            out[k] = ents
        return out

    @classmethod
    def check(cls, P, m, prep, snap):
        for k in sorted(set(snap) | set(m.ids) | set(m.toks)):
            got = snap.get(k)
            if isinstance(got, RErr):
                P.add('wrong', k, 'read error: %s' % got)
                continue
            added = m.ids.get(k, {})
            if got is None:
                if added:
                    P.add('missing', k, 'stream absent, %d entries acknowledged' % len(added), len(added))
                continue
            rma, rmm = m.rm.get(k, [set(), set()])
            maybe = m.toks.get(k, [set(), set()])[1]
            ids = set()
            cnt = collections.Counter()
            for i, t in got:
                ids.add(i)
                cnt[t] += 1
                if i in added:
                    if added[i] != t:
                        P.add('wrong', k, 'entry %s has %s; the XADD wrote %s' % (i, fmt(t, 30), added[i]))
                    elif i in rma:
                        P.add('unexpected', k, 'entry %s is present; an XDEL removed it' % i)
                elif t not in maybe:
                    P.add('unexpected', k, 'entry %s (%s) was never added' % (i, fmt(t, 30)))
            dup = sum(v - 1 for v in cnt.values() if v > 1)
            if dup:
                P.add('duplicate', k, '%d tokens in more than one entry' % dup, dup)
            miss = [i for i in added if i not in ids and i not in rma and i not in rmm]
            if miss:
                P.add('missing', k, '%d acknowledged entries absent, e.g. %s' % (len(miss), sorted(miss)[:3]), len(miss))


class TAppend(BType):
    name = 'append'
    mix = (('APPEND', 100),)

    def make(self, name, probe):
        t = self.tok(probe)
        k = '%s%s:p:%s' % (BENCH_PRE, self.name, t) if probe else self.key()

        def rec(m, rep, mt):
            m.tok(k, t, mt[4])
            if mt[4] and not probe:
                m.seq(k, mt[0], 'R', t)
        return BOp(name, ['APPEND', k, t + ';'], rec,
                   (lambda rep: (['GET', k], ('eq', t + ';'), t)) if probe else None)

    @classmethod
    def prepare(cls, m, bc):
        return TList.prepare(m, bc)

    @classmethod
    def read(cls, c, keys):
        return bulk_get(c, keys)

    @classmethod
    def check(cls, P, m, prep, snap):
        for k in sorted(set(snap) | set(m.toks)):
            s = snap.get(k)
            acked, maybe = m.toks.get(k, [set(), set()])
            if isinstance(s, RErr):
                P.add('wrong', k, 'read error: %s' % s)
                continue
            if s is None:
                if acked:
                    P.add('missing', k, 'key absent, %d tokens acknowledged' % len(acked), len(acked))
                continue
            if s and not s.endswith(';'):
                P.add('wrong', k, 'the value does not end with a full token: %s' % fmt(s[-30:], 40))
            got = [x for x in s.split(';') if x]
            cnt = collections.Counter(got)
            dup = sum(v - 1 for v in cnt.values() if v > 1)
            if dup:
                P.add('duplicate', k, '%d tokens more than once' % dup, dup)
            gs = set(cnt)
            miss = acked - gs
            if miss:
                P.add('missing', k, '%d acknowledged tokens absent, e.g. %s' % (len(miss), sorted(miss)[:3]), len(miss))
            extra = gs - acked - maybe
            if extra:
                P.add('unexpected', k, '%d tokens never written, e.g. %s' % (len(extra), sorted(extra)[:3]), len(extra))
            order_check(P, k, {t: i for i, t in enumerate(got)}, prep['seqs'].get(k, []))

    @classmethod
    def size(cls, snap):
        return sum(v.count(';') for v in snap.values() if isinstance(v, str))


BENCH_TYPES = collections.OrderedDict((t.name, t) for t in (
    TString, TCounter, TIncrex, THash, TList, TSet, TZset, TStream, TBitmap, TBitfield, THll, TGeo, TPathHash, TAppend))


def bench_worker(bc, tname, node, client, port, n_ops, go, readyq, vqs, pipe):
    """One client of one node: send n_ops writes of the mix, record the model and the latency, send the samples to
    the visibility probers of the other nodes."""
    st = {'ready': False}
    try:
        out = bench_worker_run(bc, tname, node, client, port, n_ops, go, readyq, vqs, st)
    except Exception:
        out = {'fatal': traceback.format_exc()}
        if not st['ready']:
            readyq.put(1)
    pipe.send(out)
    pipe.close()


def bench_worker_run(bc, tname, node, client, port, n_ops, go, readyq, vqs, st):
    T = BENCH_TYPES[tname]
    g = T(bc, node, client, bc['seed'] * 1000003 + bc['type_index'] * 7919 + node * 131 + client)
    m = BModel()
    lat = array.array('f')
    errs = {}
    calls = collections.Counter()
    okc = errc = samples = aborted = 0
    tmo = bc['cmd_timeout_ms'] / 1000.0
    recon = 0
    try:
        conn = Conn(HOST, port, tmo)
    except OSError:
        conn = None
    st['ready'] = True
    readyq.put(1)
    go.wait()
    others = [q for i, q in enumerate(vqs) if i != node] if vqs else []
    depth = bc['pipeline']
    rate = bc['node_rate'] / float(bc['clients']) if bc['node_rate'] else 0
    t_start = time.monotonic()
    nxt = t_start
    done = seq = 0

    def err(msg):
        e = errs.get(err_prefix(msg))
        if e is None:
            errs[err_prefix(msg)] = [1, msg[:200]]
        else:
            e[0] += 1
    while done < n_ops:
        if conn is None:
            t = time.monotonic()
            while conn is None and time.monotonic() - t < 30:
                try:
                    conn = Conn(HOST, port, tmo)
                except OSError:
                    time.sleep(0.1)
            if conn is None:
                aborted = n_ops - done
                break
            recon += 1
        cid = (node, client, recon)
        ops = [g.next() for _ in range(min(depth, n_ops - done))]
        reps = []
        failed = None
        ts = time.monotonic()
        try:
            conn.send([o.cmd for o in ops])
            for _ in ops:
                reps.append(conn.read())
        except (OSError, ConnectionError) as e:
            failed = e
        ta = time.monotonic()
        for x, o in enumerate(ops):
            seq += 1
            calls[o.name] += 1
            if x >= len(reps):
                errc += 1
                err('network: %s %s' % (type(failed).__name__, str(failed)[:80]))
                o.rec(m, None, (cid, seq, ts, ta, False))
                continue
            rep = reps[x]
            if isinstance(rep, RErr):
                errc += 1
                err('%s: %s' % (o.name, rep))
                continue
            okc += 1
            lat.append((ta - ts) * 1000.0)
            o.rec(m, rep, (cid, seq, ts, ta, True))
            if o.rm and vqs:
                tag = o.rm(rep)
                if tag:
                    for q in vqs:
                        q.put(('rm', tag))
            if o.probe and others:
                pr = o.probe(rep)
                samples += 1
                for q in others:
                    q.put(((g.w, samples), node, ta, pr[0], pr[1], pr[2]))
        if failed is not None:
            conn.close()
            conn = None
        done += len(ops)
        if rate:
            nxt += len(ops) / rate
            d = nxt - time.monotonic()
            if d > 0:
                time.sleep(d)
            else:
                nxt = time.monotonic()
    t_end = time.monotonic()
    if conn:
        conn.close()
    for q in vqs or []:
        q.close()
        q.join_thread()
    return {'ok': okc, 'err': errc, 'errs': errs, 'lat': lat, 'model': m, 'calls': dict(calls), 'samples': samples,
            'aborted': aborted, 't_start': t_start, 't_end': t_end, 'node': node, 'client': client}


def probe_seen(rep, want):
    if isinstance(rep, RErr):
        return False
    if want[0] == 'eq':
        return rep == want[1]
    return rep is not None and rep != []


def bench_prober(bc, node, port, q, pipe):
    """Run the visibility prober of one node and send its result. An exception of the prober goes into the result."""
    st = {'res': {}, 'errors': 0, 'polls': 0}
    try:
        bench_prober_run(bc, port, q, st)
    except Exception:
        st['fatal'] = traceback.format_exc()
    pipe.send(st)
    pipe.close()


def bench_prober_run(bc, port, q, st):
    """Visibility prober of one node: poll each sample of the other nodes until it is visible on this node. A sample
    is polled again after max(--vis-poll-ms, age / 20), at most 200 ms, so a long wait does not load the node. A sample
    that is visible only after --vis-timeout (for example a reply that a stopped node gives late) is a timeout. A
    LOADING or BUSY reply is not visible."""
    base = bc['vis_poll_ms'] / 1000.0
    tmo = bc['vis_timeout']
    pend = {}
    res = st['res']
    removed = set()
    ended = False
    conn = None
    while True:
        now = time.monotonic()
        wait = max(0.0, min(p[3] for p in pend.values()) - now) if pend else 0.05
        items = []
        try:
            items.append(q.get(timeout=wait) if wait > 0 else q.get_nowait())
            while True:
                items.append(q.get_nowait())
        except queue.Empty:
            pass
        for it in items:
            if it is None:
                ended = True
            elif it[0] == 'rm':
                removed.add(it[1])
                for sid in [s for s, p in pend.items() if p[4] == it[1]]:
                    res[sid] = (pend.pop(sid)[5], 'removed', it[1])
            elif it[5] in removed:
                res[it[0]] = (it[1], 'removed', it[5])
            else:
                pend[it[0]] = [it[2], it[3], it[4], 0.0, it[5], it[1]]
        if ended and not pend:
            break
        now = time.monotonic()
        due = [s for s, p in pend.items() if p[3] <= now]
        for s in [s for s in due if now - pend[s][0] >= tmo]:
            res[s] = (pend[s][5], None, pend[s][4])
            del pend[s]
        due = [s for s in due if s in pend]
        if not due:
            continue
        if conn is None:
            try:
                conn = Conn(HOST, port, 30.0)
            except OSError:
                st['errors'] += 1
                time.sleep(max(base, 0.05))
                continue
        try:
            reps = conn.pipe([pend[s][1] for s in due])
        except (OSError, ConnectionError):
            st['errors'] += 1
            conn.close()
            conn = None
            time.sleep(max(base, 0.05))
            continue
        t = time.monotonic()
        st['polls'] += len(due)
        for s, rep in zip(due, reps):
            p = pend[s]
            if probe_seen(rep, p[2]):
                res[s] = (p[5], t - p[0] if t - p[0] < tmo else None, p[4])
                del pend[s]
            elif t - p[0] >= tmo:
                res[s] = (p[5], None, p[4])
                del pend[s]
            else:
                p[3] = t + min(0.2, max(base, (t - p[0]) / 20.0))
    if conn:
        conn.close()


def bench_snapshots(cl, T):
    """Read the keys of the type on all nodes at the same time. Return a list with one snapshot (or an error) for
    each node. A node that is not ready waits as in NodeLink."""
    out = [None] * cl.a.nodes

    def one(i):
        c = cl.link_to(i, 'bench %s check' % T.name)
        try:
            out[i] = T.read(c, sorted(scan_keys(c, '%s%s:*' % (BENCH_PRE, T.name))))
        except NodeFail as e:
            out[i] = RErr('node not ready: %s' % e.reason)
        except Exception as e:
            out[i] = RErr('read failed: %s: %s' % (type(e).__name__, e))
        finally:
            c.close()
    ths = [threading.Thread(target=one, args=(i,)) for i in range(cl.a.nodes)]
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    return out


def bench_digests(conns, keys):
    """Return, for each node, the list of (TYPE, DEBUG DIGEST-VALUE) of the keys, read at the same time on all
    nodes, or an error text."""
    out = [None] * len(conns)

    def one(i):
        try:
            r = []
            for s in range(0, len(keys), 500):
                cmds = []
                for k in keys[s:s + 500]:
                    cmds += [['TYPE', k], ['DEBUG', 'DIGEST-VALUE', k]]
                r += conns[i].pipe(cmds)
            out[i] = r
        except NodeFail as e:
            out[i] = 'error %s' % e
        except Exception as e:
            out[i] = 'error %s: %s' % (type(e).__name__, e)
    ths = [threading.Thread(target=one, args=(i,)) for i in range(len(conns))]
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    return out


def bench_check(cl, T, m, prep):
    """Read all keys of the type on all nodes and check them. Return the snapshots, the problems of each node, and
    True if all nodes have the same data."""
    snaps = bench_snapshots(cl, T)
    probs = []
    for s in snaps:
        P = Probs()
        if isinstance(s, RErr):
            P.add('wrong', 'node', 'read failed: %s' % s)
        else:
            try:
                T.check(P, m, prep, s)
            except Exception as e:
                P.add('wrong', 'node', 'check failed: %s: %s' % (type(e).__name__, e))
        probs.append(P)
    return snaps, probs, all(s == snaps[0] for s in snaps[1:])


def bench_converge(cl, T, m, prep, keys, t_end, timeout):
    """Find the time from the end of the load until all nodes have the complete state. A fast poll reads TYPE and
    DEBUG DIGEST-VALUE of the written keys on all nodes. When all nodes give the same result, the full integrity check
    reads and checks all keys. If it passes, and the digests did not change during the check, the state at the end of
    that poll was complete: that time is the convergence time. Else the poll continues until the timeout. A node that
    is not ready makes a poll wait (NodeLink). The timeout does not count a poll with such a wait. A lost node stops
    the poll at once. Return the time (None if not converged), the result of the last check, and the numbers of polls
    and checks."""
    conns = [cl.link_to(i, 'bench %s convergence' % T.name) for i in range(cl.a.nodes)]
    polls = rounds = 0
    paused = 0.0
    try:
        while True:
            t0 = time.monotonic()
            ep = [c.epoch for c in conns]
            dg = bench_digests(conns, keys)
            t1 = time.monotonic()
            if [c.epoch for c in conns] != ep:
                paused += t1 - t0
            polls += 1
            same = all(isinstance(d, list) for d in dg) and all(d == dg[0] for d in dg[1:])
            late = t1 - t_end - paused >= timeout or bool(cl.lost)
            if same or late:
                snaps, probs, equal = bench_check(cl, T, m, prep)
                rounds += 1
                res = (snaps, probs, equal)
                if same and equal and not any(P.n for P in probs) and bench_digests(conns, keys) == dg:
                    return t1 - t_end, snaps, probs, equal, polls, rounds
            if late:
                return None, res[0], res[1], res[2], polls, rounds
            time.sleep(min(0.5, max(0.005, t1 - t0)))
    finally:
        for c in conns:
            c.close()


def bench_digest(cl, T):
    """Compare DEBUG DIGEST-VALUE and TYPE of each key of the type on all nodes. Retry a key that differs 3 times. A
    node that is not ready for --node-wait raises NodeFail."""
    conns = [cl.link_to(i, 'bench %s digest' % T.name) for i in range(cl.a.nodes)]
    try:
        keys = set()
        for c in conns:
            keys |= scan_keys(c, '%s%s:*' % (BENCH_PRE, T.name))
        diff = digest_pass(cl, conns, keys)
        for _ in range(3):
            if not diff:
                break
            time.sleep(1.0)
            diff = digest_pass(cl, conns, diff.keys())
    finally:
        for c in conns:
            c.close()
    return len(keys), diff


def server_cpu(cl):
    """Return the CPU seconds (user + sys, main and other threads) of each node, or None for a node that does not
    answer."""
    out = []
    for i in range(cl.a.nodes):
        try:
            c = cl.conn(i, 30)
            d = parse_info(c.cmd('INFO', 'cpu'))
            c.close()
            out.append(float(d['used_cpu_user']) + float(d['used_cpu_sys']))
        except (OSError, ConnectionError, KeyError, ValueError):
            out.append(None)
    return out


def bench_type(a, cl, bc, T):
    """Run the load of one type, then measure the convergence and check the integrity. Return the row of the table."""
    ctx = mp.get_context('fork')
    cpu0 = server_cpu(cl)
    N, C = a.nodes, a.clients
    row = {'type': T.name, 'mix': [list(x) for x in bc['mix'][T.name]], 'vis': T.vis}
    vqs = [ctx.Queue() for _ in range(N)] if T.vis else None
    pprocs, ppipes = [], []
    for i in range(N if T.vis else 0):
        rp, wp = ctx.Pipe(False)
        p = ctx.Process(target=bench_prober, args=(bc, i, cl.ports[i], vqs[i], wp))
        p.start()
        pprocs.append(p)
        ppipes.append(rp)
    go = ctx.Event()
    readyq = ctx.Queue()
    wprocs, wpipes = [], []
    for i in range(N):
        for j in range(C):
            n = a.ops // C + (1 if j < a.ops % C else 0)
            rp, wp = ctx.Pipe(False)
            p = ctx.Process(target=bench_worker, args=(bc, T.name, i, j, cl.ports[i], n, go, readyq, vqs, wp))
            p.start()
            wprocs.append(p)
            wpipes.append(rp)
    try:
        for _ in wprocs:
            readyq.get(timeout=120)
    except queue.Empty:
        for p in wprocs + pprocs:
            p.terminate()
        raise RuntimeError('the worker processes of the bench did not start in 120 s')
    go.set()
    model = BModel()
    results = []
    fatal = []
    pending = dict(zip(wpipes, wprocs))
    while pending:
        for rp in multiprocessing.connection.wait(list(pending), timeout=1.0):
            try:
                r = rp.recv()
            except EOFError:
                r = {'fatal': 'worker process ended without a result'}
            del pending[rp]
            if 'fatal' in r:
                fatal.append(r['fatal'])
                continue
            model.merge(r.pop('model'))
            results.append(r)
        for rp, p in list(pending.items()):
            if not p.is_alive() and not rp.poll():
                fatal.append('worker process exited with code %s' % p.exitcode)
                del pending[rp]
    for p in wprocs:
        p.join(10)
    for q in vqs or []:
        q.put(None)
    t_end = max([r['t_end'] for r in results] or [time.monotonic()])
    t_start = min([r['t_start'] for r in results] or [t_end])
    prep = T.prepare(model, bc)
    plog('bench %s: load done in %.1fs, waiting for convergence' % (T.name, t_end - t_start))
    conv, snaps, probs, equal, polls_c, rounds = bench_converge(cl, T, model, prep, model.keys(), t_end,
                                                                a.converge_timeout)
    cpu1 = server_cpu(cl)
    try:
        nkeys, ddiff = bench_digest(cl, T)
    except NodeFail as e:
        nkeys, ddiff = 0, {}
        fatal.append('digest compare not done: %s' % e)
    vres = {}
    perr = polls = 0
    for rp, p in zip(ppipes, pprocs):
        if rp.poll(bc['vis_timeout'] + 120):
            try:
                r = rp.recv()
            except EOFError:
                r = {'res': {}, 'errors': 1, 'polls': 0, 'fatal': 'prober process ended without a result'}
            perr += r['errors']
            polls += r['polls']
            if r.get('fatal'):
                fatal.append('prober: %s' % r['fatal'])
            for sid, v in r['res'].items():
                vres.setdefault(sid, []).append(v[1])
        else:
            fatal.append('prober process sent no result in %d s' % (bc['vis_timeout'] + 120))
        p.join(10)
        if p.is_alive():
            p.terminate()
    lat = sorted(x for r in results for x in r['lat'])
    samples = sum(r['samples'] for r in results)
    vis, tmo_n, removed, lost = [], 0, 0, 0
    for sid, lst in vres.items():
        if 'removed' in lst:
            removed += 1
        elif None in lst or len(lst) < N - 1:
            tmo_n += 1
        else:
            vis.append(max(lst) * 1000.0)
    lost = samples - len(vres) if T.vis else 0
    tmo_n += lost
    vis.sort()
    errs = collections.defaultdict(lambda: [0, ''])
    calls = collections.Counter()
    for r in results:
        calls.update(r['calls'])
        for k, (n, ex) in r['errs'].items():
            errs[k][0] += n
            errs[k][1] = ex
    pn = collections.Counter()
    for P in probs:
        pn.update(P.n)
    integ = conv is not None and equal and not ddiff and not pn
    row.update({
        'ok': sum(r['ok'] for r in results), 'err': sum(r['err'] for r in results),
        'aborted': sum(r['aborted'] for r in results), 'fatal': fatal,
        'local_p50': pctl(lat, 0.5) if lat else None, 'local_p99': pctl(lat, 0.99) if lat else None,
        'local_max': lat[-1] if lat else None,
        'vis_p50': pctl(vis, 0.5) if vis else None, 'vis_p99': pctl(vis, 0.99) if vis else None,
        'vis_max': vis[-1] if vis else None,
        'samples': samples, 'visible': len(vis), 'timeouts': tmo_n if T.vis else None, 'removed_before_seen': removed,
        'probe_errors': perr, 'probe_polls': polls,
        'converge_ms': conv * 1000.0 if conv is not None else None, 'converge_polls': polls_c,
        'check_rounds': rounds,
        'integrity': 'PASS' if integ else 'FAIL', 'nodes_equal': equal, 'keys': nkeys,
        'digest_diff': {k: v for k, v in list(ddiff.items())[:20]}, 'digest_diff_count': len(ddiff),
        'problems': {cl.names[i]: {'counts': dict(P.n), 'examples': {k: v for k, v in P.ex.items()}}
                     for i, P in enumerate(probs) if P.n},
        'elements': {cl.names[i]: T.size(s) for i, s in enumerate(snaps) if not isinstance(s, RErr)},
        'load_s': t_end - t_start, 'ops_per_s': sum(r['ok'] for r in results) / max(1e-9, t_end - t_start),
        'calls': dict(calls), 'errors': [{'prefix': k, 'count': v[0], 'example': v[1]} for k, v in
                                         sorted(errs.items(), key=lambda x: -x[1][0])],
        'notes': dict(model.notes),
        'server_cpu_s': {cl.names[i]: round(cpu1[i] - cpu0[i], 2) for i in range(N)
                         if cpu0[i] is not None and cpu1[i] is not None},
    })
    why = []
    lost = not_ready_text(cl)
    if lost:
        why.append(lost)
        row['node_not_ready'] = lost
    if row['err']:
        why.append('%d write errors' % row['err'])
    if row['aborted'] or fatal:
        why.append('%d writes not sent, %d process or check failures' % (row['aborted'], len(fatal)))
    if T.vis and tmo_n:
        why.append('%d visibility timeouts' % tmo_n)
    if conv is None and not lost:
        why.append('no converged state in %ds' % a.converge_timeout)
    if not integ:
        why.append('integrity: %s%s%s' % (', '.join('%s %d' % kv for kv in sorted(pn.items())) or 'no model problem',
                                          '' if equal else ', nodes differ',
                                          ', %d keys with another digest' % len(ddiff) if ddiff else ''))
    for opt, col, label in (('max_local_p99_ms', 'local_p99', 'local p99'), ('max_local_max_ms', 'local_max', 'local max'),
                            ('max_vis_p99_ms', 'vis_p99', 'vis p99'),
                            ('max_converge_ms', 'converge_ms', 'converge')):
        lim = getattr(a, opt)
        if lim and row[col] is not None and row[col] > lim:
            why.append('%s %.1f ms > %.1f ms' % (label, row[col], lim))
    row['status'] = 'FAIL' if why else 'PASS'
    row['why'] = why
    return row


class Throttle(threading.Thread):
    """Duty-cycle throttle of slow nodes: SIGCONT for run_ms, then SIGSTOP for stop_ms, until stop()."""

    def __init__(self, cl, idx, run_ms, stop_ms):
        super().__init__(daemon=True)
        self.cl = cl
        self.idx = idx
        self.run_s = run_ms / 1000.0
        self.stop_s = stop_ms / 1000.0
        self.ev = threading.Event()
        self.cycles = 0

    def signal(self, sig):
        for i in self.idx:
            try:
                os.kill(self.cl.pids[i], sig)
            except OSError:
                pass

    def run(self):
        while not self.ev.wait(self.run_s):
            self.signal(signal.SIGSTOP)
            time.sleep(self.stop_s)
            self.signal(signal.SIGCONT)
            self.cycles += 1
        self.signal(signal.SIGCONT)

    def stop(self):
        self.ev.set()
        self.join(10)
        self.signal(signal.SIGCONT)


def pin_node(pid, cpu):
    """Pin all threads of a process to one CPU, as 'taskset -a -c -p'. New threads get the mask of their creator."""
    tids = [int(t) for t in os.listdir('/proc/%d/task' % pid)]
    for t in tids:
        os.sched_setaffinity(t, {cpu})
    return len(tids)


def fms(v):
    if v is None:
        return 'n/a'
    return '%.3f ms' % v if v < 1000 else '%.1f ms' % v


def mix_text(mix):
    tot = float(sum(w for _, w in mix)) or 1.0
    return ', '.join('%s %g%%' % (o, round(100.0 * w / tot, 1)) for o, w in mix if w > 0)


def render_bench(B):
    c = B['config']
    L = ['mmtorture bench  %s' % B['run_dir'],
         'build: %s   src: %s' % (B.get('git_sha'), c['src']),
         'mode=%s nodes=%d topology=%s ops/node=%d keys=%d fields=%d clients/node=%d pipeline=%d node-rate=%s '
         'cmd-timeout=%d ms' % ('unique' if c['unique'] else 'shared elements', c['nodes'], c['topology'], c['ops'],
                                c['keys'], c['fields'], c['clients'], c['pipeline'], c['node_rate'] or 'no limit',
                                c['cmd_timeout_ms']),
         'visibility: sample %g, poll %g ms, timeout %d s; converge timeout %d s; bounds: local p99 %s, local max %s, '
         'vis p99 %s, converge %s' % (c['vis_sample'], c['vis_poll_ms'], c['vis_timeout'], c['converge_timeout'],
                                      fms(c['max_local_p99_ms'] or None), fms(c['max_local_max_ms'] or None),
                                      fms(c['max_vis_p99_ms'] or None),
                          fms(c['max_converge_ms'] or None)),
         'slow nodes: %s' % (B['slow'] or 'none'), '', 'Mix (writes from all nodes to shared keys)']
    for r in B['rows']:
        L.append('  %-9s %s' % (r['type'], mix_text(r['mix'])))
    L.append('')
    hdr = '%-10s %-7s %-7s %-4s %-10s %-10s %-11s %-11s %-11s %-9s %-11s %s' % (
        'Type', 'Status', 'OK', 'Err', 'Local p50', 'Local p99', 'Local max', 'Vis p50', 'Vis p99', 'Timeouts',
        'Converge', 'Integrity')
    L.append(hdr)
    for r in B['rows']:
        if r.get('status') == 'SKIP' or r.get('not_run'):
            L.append('%-10s %-7s %s' % (r['type'], r['status'], r['why'][0]))
            continue
        L.append('%-10s %-7s %-7d %-4d %-10s %-10s %-11s %-11s %-11s %-9s %-11s %s' % (
            r['type'], r['status'], r['ok'], r['err'], fms(r['local_p50']), fms(r['local_p99']), fms(r['local_max']),
            fms(r['vis_p50']) if r['vis'] else 'n/a', fms(r['vis_p99']) if r['vis'] else 'n/a',
            r['timeouts'] if r['vis'] else '-', fms(r['converge_ms']) if r['converge_ms'] is not None else '-',
            r['integrity']))
    L.append('')
    L.append('Details')
    for r in B['rows']:
        if r.get('status') == 'SKIP' or r.get('not_run'):
            continue
        L.append('  %-9s load %.2f s, %.0f writes/s; samples %d (visible %d, removed before seen %d), '
                 'vis max %s, probe polls %d; %d digest polls, %d full checks; %d keys, elements %s; server CPU s '
                 '%s' % (r['type'], r['load_s'], r['ops_per_s'], r['samples'], r['visible'],
                         r['removed_before_seen'], fms(r['vis_max']) if r['vis'] else 'n/a', r['probe_polls'],
                         r['converge_polls'], r['check_rounds'], r['keys'], r['elements'], r['server_cpu_s']))
        if r.get('settle'):
            s = r['settle']
            L.append('            note: %s did not converge; before this load the nodes %s after a wait of %.1f s'
                     % (s['after'], 'had the same data' if s['ok'] else 'did NOT have the same data', s['seconds']))
        for w in r['why']:
            L.append('            FAIL: %s' % w)
        for e in r['errors'][:5]:
            L.append('            error x%d %s' % (e['count'], fmt(e['example'], 120)))
        for f in r['fatal'][:2]:
            L.append('            failure: %s' % fmt((f.strip().splitlines() or [''])[-1], 160))
        for nn, p in r['problems'].items():
            for kind, exs in p['examples'].items():
                for x in exs[:3]:
                    L.append('            node %s %s: %s' % (nn, kind, fmt(x, 160)))
        for k, v in list(r['digest_diff'].items())[:3]:
            L.append('            digest differs: %s %s' % (k, v))
        for k, v in r['notes'].items():
            L.append('            note: %s x%d' % (k, v))
    L.append('')
    if B.get('nodes_msg'):
        L.append('Nodes: %s' % B['nodes_msg'])
    if B.get('harness_error'):
        L.append('Harness error: %s' % B['harness_error'])
    L.append('Dataset: %s' % B['final']['msg'])
    L.append('Logs: %s' % B['logs_msg'])
    L.append('RESULT: %s' % B['verdict'])
    return '\n'.join(L) + '\n'


def parse_mix(a, p):
    mix = {n: list(T.mix_for(a.unique)) for n, T in BENCH_TYPES.items()}
    for spec in a.mix or []:
        t, _, body = spec.partition('=')
        if t not in BENCH_TYPES:
            p.error('--mix: unknown type %s' % t)
        known = [o for o, _ in BENCH_TYPES[t].mix_for(a.unique)]
        w = {}
        for part in body.split(','):
            o, _, x = part.partition(':')
            o = o.strip().upper()
            if o not in known:
                p.error('--mix %s: unknown write %s (known: %s)' % (t, o, ', '.join(known)))
            try:
                w[o] = float(x)
            except ValueError:
                p.error('--mix %s: bad weight %r' % (t, x))
            if w[o] < 0:
                p.error('--mix %s: negative weight' % t)
        if not sum(w.values()) > 0:
            p.error('--mix %s: no write has a weight above 0' % t)
        mix[t] = [(o, w.get(o, 0)) for o in known]
    return mix


def run_bench(a, cl, cfg, S, run_dir):
    """Run the bench for each type, one after the other, on the same nodes. Write bench.txt and bench.json, also when
    a node is not ready or the harness has an internal error."""
    bc = {'nodes': a.nodes, 'clients': a.clients, 'keys': a.keys, 'fields': a.fields, 'pipeline': a.pipeline,
          'node_rate': a.node_rate, 'cmd_timeout_ms': a.cmd_timeout_ms, 'vis_sample': a.vis_sample,
          'vis_timeout': a.vis_timeout, 'vis_poll_ms': a.vis_poll_ms, 'seed': a.seed, 'mix': a.mix_table,
          'unique': a.unique}
    TBitfield.width = 8 if a.unique else 16
    B = {'run_dir': run_dir, 'git_sha': S.get('git_sha'), 'slow': '', 'rows': []}
    B['config'] = dict(cfg, ops=a.ops, keys=a.keys, fields=a.fields, clients=a.clients, pipeline=a.pipeline,
                       node_rate=a.node_rate, cmd_timeout_ms=a.cmd_timeout_ms, vis_sample=a.vis_sample,
                       vis_poll_ms=a.vis_poll_ms, vis_timeout=a.vis_timeout, converge_timeout=a.converge_timeout,
                       max_local_p99_ms=a.max_local_p99_ms, max_local_max_ms=a.max_local_max_ms,
                       max_vis_p99_ms=a.max_vis_p99_ms, unique=a.unique,
                       max_converge_ms=a.max_converge_ms, types=a.types_list, mix=a.mix_table,
                       slow_nodes=a.slow_nodes_list, slow_cpu=a.slow_cpu, slow_duty=a.slow_duty,
                       node_wait=a.node_wait)
    t_bench = time.time()
    thr = None
    sstop = threading.Event()
    sampler = Sampler(cl, os.path.join(run_dir, 'samples.jsonl'), sstop, 1.0,
                      ('multimaster', 'replication', 'memory', 'cpu', 'stats'))
    try:
        avail = {}
        c = cl.link_to(0, 'bench start')
        try:
            for t, T in BENCH_TYPES.items():
                if T.need:
                    r = c.cmd('COMMAND', 'INFO', T.need)
                    avail[t] = isinstance(r, list) and bool(r) and r[0] is not None
        finally:
            c.close()
        slow = []
        for nn in a.slow_nodes_list:
            i = cl.names.index(nn)
            if a.slow_cpu is not None:
                n = pin_node(cl.pids[i], a.slow_cpu)
                slow.append('%s pinned to CPU %d (%d threads)' % (nn, a.slow_cpu, n))
        if a.slow_duty:
            thr = Throttle(cl, [cl.names.index(nn) for nn in a.slow_nodes_list], *a.slow_duty)
            slow.append('%s duty cycle: run %d ms, stop %d ms (SIGSTOP/SIGCONT)' % (','.join(a.slow_nodes_list),
                                                                                    *a.slow_duty))
            thr.start()
        B['slow'] = '; '.join(slow)
        sampler.start()
        bench_types(a, cl, bc, B, avail, sampler)
    except NodeFail as e:
        plog('bench: %s' % e)
    except Exception as e:
        B['harness_error'] = harness_error(run_dir, e)
    finally:
        sstop.set()
        if sampler.is_alive():
            sampler.join(30)
        if thr:
            thr.stop()
            B['throttle_cycles'] = thr.cycles
    for t in a.types_list:
        if t not in [r['type'] for r in B['rows']]:
            B['rows'].append(not_run_row(cl, t, bc, B))
    ok, first, last = wait_converge(cl, 60, what='bench final digest wait')
    B['final'] = {'ok': ok, 'last': last,
                  'msg': ('DEBUG DIGEST and mm_digest equal on all nodes (3 polls in a row)' if ok else
                          'DEBUG DIGEST or mm_digest NOT equal on all nodes after 60 s: %s' % last)}
    t_done = time.time()
    thr_win = [{'node': nn, 'kind': 'sleep', 't': t_bench, 'end': t_done} for nn in a.slow_nodes_list if a.slow_duty]
    logs = check_logs(cl, thr_win, t_bench)
    bad = {nn: {p: n for p, n in v['counts'].items() if n} for nn, v in logs.items() if 'counts' in v}
    bad = {k: v for k, v in bad.items() if v}
    early = {nn: v['watchdog_before'] for nn, v in logs.items() if v.get('watchdog_before')}
    stops = {nn: v['watchdog_explained_by_fault'] for nn, v in logs.items() if v.get('watchdog_explained_by_fault')}
    B['logs'] = logs
    B['logs_msg'] = ('clean' if not bad else 'suspect lines: %s' % bad) + (
        '; WATCHDOG before the load (setup, not counted): %s' % early if early else '') + (
        '; WATCHDOG of a throttled node (SIGSTOP, not counted): %s' % stops if stops else '')
    fail = [r['type'] for r in B['rows'] if r['status'] == 'FAIL']
    B['nodes_msg'] = not_ready_text(cl)
    if B['nodes_msg']:
        fail.insert(0, 'nodes')
    if B.get('harness_error'):
        fail.insert(0, 'harness')
    if not ok:
        fail.append('dataset digest')
    if bad:
        fail.append('logs')
    B['verdict'] = 'FAIL (%s)' % ', '.join(fail) if fail else 'PASS'
    txt = render_bench(B)
    with open(os.path.join(run_dir, 'bench.txt'), 'w') as f:
        f.write(txt)
    with open(os.path.join(run_dir, 'bench.json'), 'w') as f:
        json.dump(B, f, indent=1, default=str)
    print(txt)
    plog('bench verdict %s (%s)' % (B['verdict'], os.path.basename(run_dir)))
    if B.get('harness_error'):
        return 3
    return 1 if fail else 0


def not_run_row(cl, t, bc, B):
    """Return the table row of a type that the bench did not run."""
    if cl.lost:
        why = 'not run: %s' % not_ready_text(cl)
    elif B.get('harness_error'):
        why = 'no result: harness error'
    else:
        why = 'no result'
    return {'type': t, 'status': 'FAIL', 'not_run': True, 'mix': bc['mix'][t], 'why': [why]}


def bench_types(a, cl, bc, B, avail, sampler):
    """Run the bench of each type and add its row to B. After a lost node, the other types do not run."""
    for ti, t in enumerate(a.types_list):
        T = BENCH_TYPES[t]
        if T.need and not avail.get(t):
            B['rows'].append({'type': t, 'status': 'SKIP', 'mix': bc['mix'][t],
                              'why': ['the server has no %s command' % T.need]})
            plog('bench %s: SKIP (no %s)' % (t, T.need))
            continue
        if cl.lost:
            B['rows'].append(not_run_row(cl, t, bc, B))
            plog('bench %s: not run, %s' % (t, not_ready_text(cl)))
            continue
        bc['type_index'] = ti
        sampler.label = t
        settle = None
        prev = [r for r in B['rows'] if r.get('status') != 'SKIP' and not r.get('not_run')]
        if prev and prev[-1]['converge_ms'] is None:
            plog('bench %s: the last type did not converge; wait until all nodes have the same data' % t)
            t0 = time.time()
            ok, _, _ = wait_converge(cl, a.converge_timeout, what='bench %s settle wait' % t)
            settle = {'after': prev[-1]['type'], 'ok': ok, 'seconds': round(time.time() - t0, 1)}
            if cl.lost:
                B['rows'].append(not_run_row(cl, t, bc, B))
                continue
        plog('bench %s: start (%d writes on each of %d nodes, mix %s)' % (t, a.ops, a.nodes, mix_text(bc['mix'][t])))
        r = bench_type(a, cl, bc, T)
        r['settle'] = settle
        B['rows'].append(r)
        plog('bench %s: %s ok=%d err=%d local p50/p99 %s/%s vis p50/p99 %s/%s timeouts %s converge %s '
             'integrity %s%s' % (t, r['status'], r['ok'], r['err'], fms(r['local_p50']), fms(r['local_p99']),
                                 fms(r['vis_p50']), fms(r['vis_p99']), r['timeouts'],
                                 fms(r['converge_ms']) if r['converge_ms'] is not None else '-', r['integrity'],
                                 ' (%s)' % '; '.join(r['why']) if r['why'] else ''))


def harness_error(run_dir, e):
    """Write the traceback of an internal error of the harness to harness-error.txt, log one line, stop the child
    processes of the load (they can wait for a message that does not come), and return the text for the report."""
    path = os.path.join(run_dir, 'harness-error.txt')
    try:
        with open(path, 'a') as f:
            f.write(traceback.format_exc() + '\n')
    except OSError:
        pass
    for p in mp.active_children():
        p.terminate()
    msg = 'internal error of mmtorture: %s: %s (traceback in %s)' % (type(e).__name__, fmt(e, 200), path)
    plog('HARNESS ERROR %s' % msg)
    return msg


def parse_args(argv):
    p = argparse.ArgumentParser(description='Valkey multi-master torture harness')
    which = shutil.which('valkey-server')
    p.add_argument('--src', default=os.environ.get('VALKEY_SRC') or (os.path.dirname(which) if which else None),
                   help='directory with valkey-server and valkey-cli (default: VALKEY_SRC, else the PATH)')
    p.add_argument('--topology', choices=['mesh', 'chain', 'tester', 'pair'], default='mesh')
    p.add_argument('--nodes', type=int, default=None)
    p.add_argument('--base-port', type=int, default=PORT_MIN)
    p.add_argument('--duration', type=int, default=120)
    p.add_argument('--workers', type=int, default=4, help='worker threads per node')
    p.add_argument('--depth', type=int, default=8, help='pipeline depth')
    p.add_argument('--rate', type=float, default=0, help='ops/s cap per worker, 0 = unlimited')
    p.add_argument('--model-ratio', type=float, default=0.55, help='share of model ops')
    p.add_argument('--model-keys', type=int, default=24, help='keys per model family')
    p.add_argument('--chaos-keys', type=int, default=40, help='chaos keys per type')
    p.add_argument('--chaos-ttl', type=int, default=20, help='max chaos TTL in seconds')
    p.add_argument('--slow-ms', type=int, default=500)
    p.add_argument('--hll-reads', action='store_true', help='PFCOUNT reads on chaos HLL keys (they write the cached cardinality, which is not replicated)')
    p.add_argument('--only', default='', help='comma list of chaos write commands to run (isolation). MULTI and EVAL are toggles')
    p.add_argument('--hll-tol', type=float, default=0.02)
    p.add_argument('--converge-timeout', type=int, default=120)
    p.add_argument('--node-wait', type=int, default=300,
                   help='seconds that a check, or the start of a node, waits for a node that answers LOADING or '
                        'BUSY, gives no reply, or closes the connection. After this time the node is lost and the run '
                        'fails.')
    p.add_argument('--faults', action='store_true')
    p.add_argument('--fault-interval', type=float, default=15.0)
    p.add_argument('--fault-kinds', default='kill,link,sleep,bgsave',
                   help='comma list of kill, link, sleep, bgsave, fullsync')
    p.add_argument('--kill-loss-window', type=float, default=1.5,
                   help='seconds before a kill -9 in which the acked writes of the killed node can be lost (not sent yet)')
    p.add_argument('--prefill-mb', type=int, default=0, help='write about this many MB before the load')
    p.add_argument('--seed', type=int, default=None)
    p.add_argument('--keep', action='store_true', help='leave the nodes running at the end')
    p.add_argument('--server-args', default='', help='extra valkey-server arguments')
    p.add_argument('--out', default=os.path.join(HERE, 'runs'))
    b = p.add_argument_group('bench mode (--bench): a per-type table of latency, visibility, convergence, integrity')
    b.add_argument('--bench', action='store_true', help='run the per-type bench in place of the torture load')
    b.add_argument('--types', default='all', help='comma list of types, or all: %s' % ','.join(BENCH_TYPES))
    b.add_argument('--ops', type=int, default=20000, help='writes of each node for each type')
    b.add_argument('--keys', type=int, default=8, help='shared keys of each type')
    b.add_argument('--fields', type=int, default=64, help='fields, members, bits or slots of each key')
    b.add_argument('--unique', action='store_true',
                   help='each write adds a new field, member, offset or token (with --keys 1: one hot key that grows)')
    b.add_argument('--clients', type=int, default=4, help='connections (processes) for each node')
    b.add_argument('--pipeline', type=int, default=1, help='writes in each pipeline of a connection')
    b.add_argument('--node-rate', type=float, default=0, help='maximum writes per second of each node, 0 = no limit')
    b.add_argument('--cmd-timeout-ms', type=int, default=5000, help='reply timeout of a write')
    b.add_argument('--vis-sample', type=float, default=0.01, help='part of the writes that the visibility probe follows')
    b.add_argument('--vis-timeout', type=int, default=60, help='seconds until a sampled write that is not visible is a timeout')
    b.add_argument('--vis-poll-ms', type=float, default=1.0, help='shortest poll interval of the visibility probe')
    b.add_argument('--max-local-p99-ms', type=float, default=0, help='FAIL a type above this local p99, 0 = no bound')
    b.add_argument('--max-local-max-ms', type=float, default=0, help='FAIL a type above this local max, 0 = no bound')
    b.add_argument('--max-vis-p99-ms', type=float, default=0, help='FAIL a type above this visibility p99, 0 = no bound')
    b.add_argument('--max-converge-ms', type=float, default=0, help='FAIL a type above this convergence time, 0 = no bound')
    b.add_argument('--mix', action='append', metavar='TYPE=WRITE:W,...',
                   help='replace the write mix of a type, e.g. hash=HSET:50,HDEL:50 (repeat for more types)')
    b.add_argument('--slow-nodes', default='', help='comma list of node names (a, b, ...) that are slow')
    b.add_argument('--slow-cpu', type=int, default=None, help='pin the slow nodes to this CPU')
    b.add_argument('--slow-duty', default='', metavar='RUN_MS:STOP_MS',
                   help='stop the slow nodes for STOP_MS after each RUN_MS (SIGSTOP/SIGCONT)')
    a = p.parse_args(argv)
    if not a.src or not os.path.exists(os.path.join(a.src, 'valkey-server')):
        p.error('no valkey-server: give --src DIR or set VALKEY_SRC')
    if a.nodes is None:
        a.nodes = 2 if a.topology == 'pair' else 3
    if a.seed is None:
        a.seed = int(time.time()) % 100000
    if a.node_wait < 1:
        p.error('--node-wait must be 1 or more')
    bad = set(a.fault_kinds.split(',')) - {'kill', 'link', 'sleep', 'bgsave', 'fullsync'}
    if bad:
        p.error('unknown fault kinds: %s' % ','.join(sorted(bad)))
    if a.bench:
        parse_bench_args(a, p)
    if 'FLUSHALL' in a.only.upper().split(',') and a.model_ratio != 0:
        print('--only FLUSHALL: --model-ratio is set to 0', file=sys.stderr)
        a.model_ratio = 0.0
    return a


def parse_bench_args(a, p):
    """Check the bench options and set types_list, mix_table, slow_nodes_list and slow_duty."""
    a.types_list = list(BENCH_TYPES) if a.types == 'all' else [t.strip() for t in a.types.split(',') if t.strip()]
    bad = [t for t in a.types_list if t not in BENCH_TYPES]
    if bad or not a.types_list:
        p.error('--types: unknown %s (known: %s)' % (','.join(bad) or 'empty list', ','.join(BENCH_TYPES)))
    if len(set(a.types_list)) != len(a.types_list):
        p.error('--types: a type is in the list more than once')
    for opt in ('ops', 'keys', 'fields', 'clients', 'pipeline', 'cmd_timeout_ms', 'vis_timeout'):
        if getattr(a, opt) < 1:
            p.error('--%s must be 1 or more' % opt.replace('_', '-'))
    if not 0 <= a.vis_sample <= 1:
        p.error('--vis-sample must be in 0..1')
    if a.vis_poll_ms <= 0 or a.node_rate < 0:
        p.error('--vis-poll-ms must be above 0 and --node-rate 0 or more')
    a.mix_table = parse_mix(a, p)
    nodes = a.nodes or (2 if a.topology == 'pair' else 3)
    names = [chr(ord('a') + i) for i in range(nodes)]
    a.slow_nodes_list = [x.strip() for x in a.slow_nodes.split(',') if x.strip()]
    bad = [x for x in a.slow_nodes_list if x not in names]
    if bad:
        p.error('--slow-nodes: unknown node %s (nodes: %s)' % (','.join(bad), ','.join(names)))
    if a.slow_duty and not re.match(r'^\d+:\d+$', a.slow_duty):
        p.error('--slow-duty must be RUN_MS:STOP_MS')
    a.slow_duty = tuple(int(x) for x in a.slow_duty.split(':')) if a.slow_duty else None
    if a.slow_duty and (a.slow_duty[0] < 1 or a.slow_duty[1] < 1):
        p.error('--slow-duty: both times must be 1 ms or more')
    if a.slow_cpu is not None and a.slow_cpu not in os.sched_getaffinity(0):
        p.error('--slow-cpu %d is not an available CPU' % a.slow_cpu)
    if (a.slow_cpu is not None or a.slow_duty) and not a.slow_nodes_list:
        p.error('--slow-cpu and --slow-duty need --slow-nodes')
    if a.slow_nodes_list and a.slow_cpu is None and not a.slow_duty:
        p.error('--slow-nodes needs --slow-cpu or --slow-duty')


def setup_error(msg):
    plog('SETUP ERROR %s' % msg)
    sys.exit(2)


def main(argv=None):
    a = parse_args(argv or sys.argv[1:])
    a.src = os.path.abspath(a.src)
    if a.topology == 'pair' and a.nodes != 2:
        setup_error('pair needs --nodes 2')
    if a.topology == 'tester' and a.nodes != 3:
        setup_error('tester needs --nodes 3')
    if a.topology in ('mesh', 'chain') and a.nodes < 2:
        setup_error('need at least 2 nodes')
    if a.base_port < PORT_MIN or a.base_port + a.nodes - 1 > PORT_MAX:
        setup_error('ports must stay in %d-%d' % (PORT_MIN, PORT_MAX))
    for b in ('valkey-server', 'valkey-cli'):
        if not os.access(os.path.join(a.src, b), os.X_OK):
            setup_error('missing %s in %s' % (b, a.src))
    global FAULTS_ON
    FAULTS_ON = a.faults
    stamp = time.strftime('%Y%m%d-%H%M%S')
    run_dir = os.path.join(os.path.abspath(a.out), '%s-%s%s' % (stamp, a.topology, '-bench' if a.bench else ''))
    os.makedirs(os.path.join(run_dir, 'nodes'), exist_ok=True)
    cl = Cluster(a, run_dir)
    for i in range(a.nodes):
        if cl.alive(i):
            setup_error('port %d already in use by a running server' % cl.ports[i])
    cfg = {'topology': a.topology, 'nodes': a.nodes, 'duration': a.duration, 'workers': a.workers, 'depth': a.depth,
           'rate': a.rate, 'model_ratio': a.model_ratio, 'model_keys': a.model_keys, 'chaos_keys': a.chaos_keys,
           'chaos_ttl': a.chaos_ttl, 'slow_ms': a.slow_ms, 'seed': a.seed, 'faults': a.faults, 'src': a.src, 'hll_reads': a.hll_reads, 'only': a.only,
           'prefill_mb': a.prefill_mb, 'fault_kinds': a.fault_kinds, 'node_wait': a.node_wait}
    with open(os.path.join(run_dir, 'config.json'), 'w') as f:
        json.dump(cfg, f, indent=1)
    plog('start run %s topology=%s nodes=%d duration=%ds faults=%s seed=%d' % (os.path.basename(run_dir), a.topology,
                                                                             a.nodes, a.duration, a.faults, a.seed))
    sha = ''
    try:
        sha = open(os.path.join(a.src, 'GIT_SHA')).read().strip()
    except OSError:
        try:
            sha = subprocess.run([os.path.join(a.src, 'valkey-server'), '--version'], capture_output=True, text=True,
                                 timeout=10).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            pass
    cfg['git_sha'] = sha
    S = {'run_dir': run_dir, 'config': cfg, 'checks': {}, 'git_sha': sha}
    try:
        try:
            for i in range(a.nodes):
                cl.start_node(i)
            for i in range(a.nodes):
                cl.link(i)
            for i in range(a.nodes):
                ok, info = cl.ready(i, 40)
                if not ok:
                    raise RuntimeError('node %s not ready: %s' % (cl.names[i], {k: v for k, v in info.items() if k.startswith('mm_')}))
        except Exception as e:
            plog('SETUP ERROR %s' % e)
            S['verdict'] = 'ERROR'
            S['setup_error'] = str(e)
            with open(os.path.join(run_dir, 'summary.json'), 'w') as f:
                json.dump(S, f, indent=1, default=str)
            return 2
        plog('nodes up and mm ready (ports %s)' % cl.ports)
        if a.bench:
            return run_bench(a, cl, cfg, S, run_dir)
        try:
            S['functions_replicated_at_start'] = load_functions(cl, cfg)
            if a.prefill_mb:
                prefill(cl, a)
                ok, first, last = wait_converge(cl, max(a.converge_timeout, 300), what='prefill convergence wait')
                plog('prefill convergence: %s' % ('%.1fs' % first if ok else 'NOT converged'))
            if cl.lost:
                raise NodeFail(*sorted(cl.lost.items())[0])
            return run_load_and_checks(a, cl, cfg, S, run_dir)
        except NodeFail as e:
            S['checks']['nodes'] = {'status': 'FAIL', 'msg': '%s. No other check ran.' % (not_ready_text(cl) or e)}
            return early_verdict(S, run_dir, 'nodes', 1)
        except Exception as e:
            S['checks']['harness'] = {'status': 'FAIL', 'msg': harness_error(run_dir, e)}
            return early_verdict(S, run_dir, 'harness', 3)
    finally:
        if not a.keep:
            cl.stop_all()
            plog('nodes stopped')


def wait_faults(faults, limit):
    """Wait until the fault thread ends its last fault, at most limit seconds, so that no fault changes a node during
    the checks."""
    t = time.time()
    while faults.is_alive() and time.time() - t < limit:
        faults.join(15)
        if faults.is_alive():
            plog('wait for the last fault to end (%.0f s of %d s)' % (time.time() - t, limit))
    if faults.is_alive():
        plog('the last fault did not end in %d s. The checks start now.' % limit)


def final_dataset(cl):
    """Return DBSIZE, used memory and the key count of each database of each node."""
    fin = {}
    for i, nn in enumerate(cl.names):
        c = cl.link_to(i, 'final dataset read')
        try:
            r = c.pipe([['DBSIZE'], ['INFO', 'memory'], ['INFO', 'keyspace']])
            fin[nn] = {'dbsize': r[0], 'used_memory_human': parse_info(r[1]).get('used_memory_human'),
                       'keyspace': {k: v.split(',')[0] for k, v in parse_info(r[2]).items()}}
        except NodeFail as e:
            fin[nn] = {'error': e.reason}
        finally:
            c.close()
    return fin


def early_verdict(S, run_dir, what, code):
    """Write summary.txt and summary.json of a run that stopped before the end of its checks."""
    S['verdict'] = 'FAIL (%s)' % (', '.join(k for k, v in S['checks'].items() if v['status'] == 'FAIL') or what)
    L = ['mmtorture summary  %s' % run_dir, 'build: %s' % S.get('git_sha'), 'RESULT: %s' % S['verdict'], '']
    for name, c in S['checks'].items():
        L.append('  [%-4s] %-14s %s' % (c['status'], name, c['msg']))
    txt = '\n'.join(L) + '\n'
    with open(os.path.join(run_dir, 'summary.txt'), 'w') as f:
        f.write(txt)
    with open(os.path.join(run_dir, 'summary.json'), 'w') as f:
        json.dump(S, f, indent=1, default=str)
    print(txt)
    plog('verdict %s (%s)' % (S['verdict'], os.path.basename(run_dir)))
    return code


def run_load_and_checks(a, cl, cfg, S, run_dir):
    stop = mp.Event()
    pstop = threading.Event()
    t_start = time.time()
    end = t_start + a.duration
    ctx = mp.get_context('fork')
    procs = []
    pipes = []
    for i in range(a.nodes):
        rp, wp = ctx.Pipe(False)
        pr = ctx.Process(target=node_proc, args=(cfg, cl.names[i], cl.ports[i], end, stop, wp))
        pr.start()
        procs.append(pr)
        pipes.append(rp)
    probers = [Prober(cl, i, pstop) for i in range(a.nodes)]
    for p in probers:
        p.start()
    sampler = Sampler(cl, os.path.join(run_dir, 'samples.jsonl'), pstop)
    sampler.start()
    faults = None
    if a.faults:
        faults = Faults(cl, pstop, end, a.fault_kinds.split(','), a.fault_interval, a.seed)
        faults.start()
    plog('load started (%d procs x %d threads, %ds)' % (a.nodes, a.workers, a.duration))
    results = {}
    try:
        while time.time() < end + 1:
            time.sleep(0.5)
    except KeyboardInterrupt:
        stop.set()
    stop.set()
    for i in range(a.nodes):
        if pipes[i].poll(60):
            results[cl.names[i]] = pipes[i].recv()
        else:
            plog('worker process of node %s sent no result' % cl.names[i])
    for pr in procs:
        pr.join(10)
    if faults:
        wait_faults(faults, max(300, a.node_wait))
    flog = faults.log if faults else []
    pstop.set()
    for p in probers:
        p.join(5)
    sampler.join(10)
    plog('load stopped, waiting for convergence')
    t_check = time.time()
    kill_used = any(f['kind'] == 'kill' or f.get('killed') for f in flog)

    ok, first, last = wait_converge(cl, a.converge_timeout)
    conv_msg = 'NOT converged after %ds' % a.converge_timeout
    if ok:
        conv_msg = 'converged: first equal poll %.1fs after the wait began, 3 stable polls' % first
    elif not_ready_text(cl, last):
        conv_msg += ' (%s)' % not_ready_text(cl, last)
    S['convergence'] = {'ok': ok, 'seconds': first, 'msg': conv_msg, 'last': last}
    plog('convergence: %s' % conv_msg)
    if not ok:
        dc = {}
        for i, nn in enumerate(cl.names):
            c = cl.link_to(i, 'DEBUG MM-DIGEST-CHECK')
            try:
                dc[nn] = fmt(c.cmd('DEBUG', 'MM-DIGEST-CHECK'), 300)
            except NodeFail as e:
                dc[nn] = 'not done: %s' % e.reason
            finally:
                c.close()
        S['convergence']['mm_digest_check'] = dc
        plog('DEBUG MM-DIGEST-CHECK: %s' % dc)

    model = Model()
    calls = collections.Counter()
    for nn, r in results.items():
        model.merge(r['model'])
        calls.update(r['calls'])
    try:
        diff = check_diff(cl, a)
        plog('key diff done: %d keys, %d differ' % (diff['total_keys'], diff['diff_count']))
    except NodeFail as e:
        diff = empty_diff(str(e))
        plog('key diff not done: %s' % e)
    S['diff'] = diff
    try:
        fok, flibs = check_functions(cl)
        plog('function check: %s' % ('equal' if fok else 'DIFFERENT %s' % flibs))
    except NodeFail as e:
        fok, flibs = None, str(e)
        plog('function check not done: %s' % e)
    S['functions'] = {'ok': fok, 'libs': flibs}
    lost = set()
    mism, mprobs = check_model(cl, model, a, lost)
    hard = [m for m in mism if m['hard']]
    plog('model check done: %d mismatches (%d hard), %d keys or nodes not checked' % (len(mism), len(hard),
                                                                                      len(mprobs)))
    marks = {}
    for r in results.values():
        marks.update(r.get('token_marks', {}))
    kloss = explain_kill_losses(lost, marks, flog, a.kill_loss_window)
    S['model'] = {'mismatches': mism, 'not_checked': mprobs, 'keys': {'num': len(model.num), 'sets': len(model.sets)},
                  'kill_losses': kloss}
    S['final'] = final_dataset(cl)
    logs = check_logs(cl, flog, check_from=t_check)
    S['logs'] = logs

    tot, per = error_tables(results)
    table = []
    for (name, cls, pre), (n, ex) in sorted(tot.items(), key=lambda x: (x[0][1] != 'unexpected', -x[1][0])):
        table.append({'cmd': name, 'cls': cls, 'prefix': pre, 'count': n, 'example': ex})
    unexp = sum(t['count'] for t in table if t['cls'] == 'unexpected')
    fault_errs = sum(t['count'] for t in table if t['cls'] == 'fault')
    conn_errs = collections.Counter()
    for r in results.values():
        conn_errs.update(r['conn_err_msgs'])
    S['errors'] = {'table': table, 'unexpected_total': unexp, 'fault_related_total': fault_errs, 'conn': dict(conn_errs),
                   'per_node': {nn: [{'cmd': k[0], 'cls': k[1], 'prefix': k[2], 'count': v[0]} for k, v in d.items()]
                                for nn, d in per.items()}}
    S['calls'] = dict(calls)
    S['faults'] = flog
    S['throughput'] = {}
    for nn, r in results.items():
        cmds = sum(r['calls'].values())
        S['throughput'][nn] = {'commands': cmds, 'cmds_per_s': cmds / max(1, a.duration), 'lat_p50': r['lat_p50'],
                               'lat_p99': r['lat_p99'], 'lat_max': r['lat_max'], 'conn_errors': r['conn_errors'],
                               'maybe_ops': r['maybe_ops'], 'slow_batches': len(r['slow']),
                               'slow_batch_samples': [(now_str(t), round(d)) for t, d in r['slow'][:20]]}

    S['probes'] = {}
    unexplained_total = 0
    with open(os.path.join(run_dir, 'probes.jsonl'), 'w') as pf:
        for i, p in enumerate(probers):
            for t, pi, qi in p.rows:
                pf.write(json.dumps({'t': round(t, 3), 'node': cl.names[i], 'ping_ms': round(pi, 2), 'info_ms': round(qi, 2)}) + '\n')
    for i, p in enumerate(probers):
        nn = cl.names[i]
        wins = [(f['t'] - 1, f['end'] + 3) for f in flog if f['node'] == nn and stall_fault(f)]
        pings = [r[1] for r in p.rows]
        infos = [r[2] for r in p.rows]
        slow = []
        for t, pi, qi in p.rows:
            if pi >= a.slow_ms or qi >= a.slow_ms:
                slow.append({'t': t, 'time': now_str(t), 'ping_ms': pi, 'info_ms': qi,
                             'explained': any(x <= t <= y for x, y in wins)})
        un = sum(1 for s in slow if not s['explained'])
        unexplained_total += un
        S['probes'][nn] = {'count': len(p.rows), 'ping_max': max(pings or [0]), 'ping_p99': pctl(pings, 0.99),
                           'info_max': max(infos or [0]), 'info_p99': pctl(infos, 0.99), 'slow_total': len(slow),
                           'slow_unexplained': un, 'slow_samples': slow, 'probe_errors': len(p.errors),
                           'probe_error_samples': [(now_str(t), m) for t, m in p.errors[:5]]}

    chk = S['checks']
    chk['nodes'] = {'status': 'FAIL' if cl.lost else 'PASS',
                    'msg': not_ready_text(cl) if cl.lost else 'all nodes answered the checks (--node-wait %d s)' % a.node_wait}
    chk['convergence'] = {'status': 'PASS' if ok else 'FAIL', 'msg': conv_msg}
    if mprobs:
        chk['model'] = {'status': 'FAIL', 'msg': '%d keys or nodes not checked, e.g. %s' % (len(mprobs), mprobs[0])}
    elif not hard and not mism:
        chk['model'] = {'status': 'PASS', 'msg': 'all model keys match on all nodes'}
    elif not hard:
        chk['model'] = {'status': 'WARN', 'msg': '%d soft mismatches (HLL tolerance only)' % len(mism)}
    elif kill_used:
        other = [m for m in hard if m['kind'] not in KILL_LOSS_KINDS and not m['kind'].startswith('hll')]
        if other:
            chk['model'] = {'status': 'FAIL', 'msg': '%d mismatches that a kill -9 does not explain, e.g. %s %s on %s' % (
                len(other), other[0]['key'], other[0]['kind'], other[0]['node'])}
        elif kloss['unexplained']:
            chk['model'] = {'status': 'FAIL', 'msg': '%d acked tokens lost that a kill -9 does not explain (not sent by the killed node in the %.1f s before its kill), e.g. %s' % (
                kloss['unexplained'], kloss['window_s'], ', '.join(kloss['unexplained_samples'][:3]))}
        else:
            win = '; '.join('%d tokens of %s from %.3f to %.3f s before its kill -9 at %s' % (
                k['tokens'], k['node'], k['oldest_s'], k['newest_s'], k['kill']) for k in kloss['per_kill'])
            chk['model'] = {'status': 'WARN', 'msg': '%d mismatches with kill -9 faults: acked writes of a killed node that it had not sent yet (%s)' % (
                len(hard), win or 'no lost token has a send time')}
    else:
        chk['model'] = {'status': 'FAIL', 'msg': '%d mismatches' % len(hard)}
    if diff.get('error'):
        chk['key-diff'] = {'status': 'FAIL', 'msg': 'not done: %s' % diff['error']}
    else:
        chk['key-diff'] = {'status': 'PASS' if diff['diff_count'] == 0 else 'FAIL',
                           'msg': '%d keys compared, %d differ, %d only on some nodes' % (
                               diff['total_keys'], diff['diff_count'], diff['only_on_some_nodes'])}
    chk['functions'] = {'status': 'PASS' if fok else 'FAIL',
                        'msg': 'same libraries on all nodes: %s' % flibs if fok else
                        'not done: %s' % flibs if fok is None else 'libraries differ: %s' % flibs}
    bad = {nn: {p: c for p, c in v['counts'].items() if c} for nn, v in logs.items() if 'counts' in v}
    bad = {k: v for k, v in bad.items() if v}
    chk['logs'] = {'status': 'PASS' if not bad else 'FAIL', 'msg': 'clean' if not bad else 'suspect lines: %s' % bad}
    chk['errors'] = {'status': 'PASS' if unexp == 0 else 'FAIL', 'msg': '%d unexpected error replies (+%d LOADING/MASTERDOWN during faults)' % (unexp, fault_errs)}
    chk['probes'] = {'status': 'PASS' if unexplained_total == 0 else 'FAIL',
                     'msg': '%d slow probes (>= %d ms) not explained by a fault' % (unexplained_total, a.slow_ms)}
    chk['workers'] = {'status': 'PASS' if len(results) == a.nodes and (a.model_ratio == 0 or sum(
        r['acked_model_ops'] for r in results.values()) > 0) else 'FAIL', 'msg': '%d model ops acked' % sum(
        r['acked_model_ops'] for r in results.values())}
    fail = [k for k, v in chk.items() if v['status'] == 'FAIL']
    S['verdict'] = 'FAIL (%s)' % ', '.join(fail) if fail else 'PASS'
    txt = render_text(S)
    with open(os.path.join(run_dir, 'summary.txt'), 'w') as f:
        f.write(txt)
    with open(os.path.join(run_dir, 'summary.json'), 'w') as f:
        json.dump(S, f, indent=1, default=str)
    print(txt)
    plog('verdict %s (%s)' % (S['verdict'], os.path.basename(run_dir)))
    return 1 if fail else 0


if __name__ == '__main__':
    sys.exit(main())
