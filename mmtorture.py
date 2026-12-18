# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""mmtorture: a load and check harness for a Valkey multi-master setup.

It sends mixed commands to all nodes at the same time, then checks that the nodes have the same data.
See README.md. It uses only the Python 3 standard library.
"""
import argparse
import array
import collections
import json
import multiprocessing as mp
import os
import random
import shutil
import re
import signal
import socket
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PORT_MIN, PORT_MAX = 7801, 7899
HOST = '127.0.0.1'
FAULTS_ON = False


class RErr(str):
    """An error reply from the server."""


class Conn:
    """Minimal RESP2 client with pipelining."""

    def __init__(self, host, port, timeout=30.0):
        self.s = socket.create_connection((host, port), timeout=5)
        self.s.settimeout(timeout)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        self.p = 0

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
        ops = [g.op() for _ in range(depth)]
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
    out.append((st, model))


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
    for st, m in outs:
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
        'acked_model_ops': acked, 'model': model,
    }
    pipe.send(res)
    pipe.close()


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
        os.makedirs(self.dirs[i], exist_ok=True)
        p = subprocess.run(self.args(i), capture_output=True, text=True)
        if p.returncode != 0:
            raise RuntimeError('start %s failed: %s' % (self.names[i], p.stderr or p.stdout))
        t = time.time()
        while time.time() - t < 20:
            if self.alive(i):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError('node %s did not answer PING' % self.names[i])
        c = self.conn(i)
        self.pids[i] = int(parse_info(c.cmd('INFO', 'server'))['process_id'])
        c.close()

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
        while time.time() - t < 10 and any(self.alive(i) for i in range(self.a.nodes)):
            time.sleep(0.2)
        for i in range(self.a.nodes):
            if self.pids[i] and self.alive(i):
                try:
                    os.kill(self.pids[i], signal.SIGKILL)
                except OSError:
                    pass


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

    def __init__(self, cl, path, stop, interval=5.0):
        super().__init__(daemon=True)
        self.cl = cl
        self.path = path
        self.stop_ev = stop
        self.interval = interval

    def sample(self):
        with open(self.path, 'a') as f:
            for i in range(self.cl.a.nodes):
                row = {'t': time.time(), 'node': self.cl.names[i]}
                try:
                    c = self.cl.conn(i, 10)
                    for sec in ('multimaster', 'replication', 'memory'):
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
            c = cl.conn(i, 15)
            r = c.cmd('DEBUG', 'SLEEP', 2)
            c.close()
            f['detail'] = 'DEBUG SLEEP 2 -> %s' % r
        elif kind == 'bgsave':
            c = cl.conn(i, 15)
            r = c.cmd('BGSAVE')
            c.close()
            f['detail'] = 'BGSAVE -> %s' % r
        elif kind == 'fullsync':
            self.fullsync(i, f)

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
    out = []
    for lib in r if isinstance(r, list) else []:
        d = {lib[j]: lib[j + 1] for j in range(0, len(lib) - 1, 2)}
        out.append((d.get('library_name'), d.get('library_code')))
    return sorted(out)


def load_functions(cl, cfg):
    """Load the function libraries on node a and wait until all nodes have them. If they do not come, load them on each
    node. Keep the FUNCTION DUMP payload for FUNCTION RESTORE."""
    c = cl.conn(0)
    for lib in (LIB_M, LIB_A):
        r = c.cmd('FUNCTION', 'LOAD', 'REPLACE', lib)
        if isinstance(r, RErr):
            raise RuntimeError('FUNCTION LOAD on a: %s' % r)
    cfg['fdump'] = c.cmd('FUNCTION', 'DUMP')
    want = fn_libs(c)
    c.close()
    t = time.time()
    while time.time() - t < 15:
        got = []
        for i in range(cl.a.nodes):
            c = cl.conn(i)
            got.append(fn_libs(c))
            c.close()
        if all(g == want for g in got):
            plog('function libraries replicated to all nodes in %.1fs' % (time.time() - t))
            return True
        time.sleep(0.3)
    plog('function libraries not on all nodes after 15s: load them on each node')
    for i in range(cl.a.nodes):
        c = cl.conn(i)
        for lib in (LIB_M, LIB_A):
            c.cmd('FUNCTION', 'LOAD', 'REPLACE', lib)
        c.close()
    return False


def check_functions(cl, timeout=30):
    """Poll until all nodes have the same function libraries."""
    t = time.time()
    libs = {}
    while time.time() - t < timeout:
        libs = {}
        for i, nn in enumerate(cl.names):
            c = cl.conn(i, 20)
            libs[nn] = fn_libs(c)
            c.close()
        if len({repr(v) for v in libs.values()}) == 1:
            return True, {nn: [x[0] for x in v] for nn, v in libs.items()}
        time.sleep(1.0)
    return False, {nn: [(x[0], len(x[1] or ''), hash(x[1]) & 0xffff) for x in v] for nn, v in libs.items()}


def prefill(cl, a):
    """Write about --prefill-mb MB with pipelined real writes, split over all nodes: strings of 1000 bytes and hashes of
    8 fields of 100 bytes. The keys are 'f:<node>:<n>' and 'f:h:<node>:<n>'."""
    target = a.prefill_mb * 1024 * 1024 // a.nodes
    errs = []

    def one(i):
        c = cl.conn(i, 120)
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


def wait_converge(cl, timeout, need=3):
    """Poll until the digests of all nodes are equal for 'need' polls in a row."""
    t0 = time.time()
    good = 0
    first = None
    last = {}
    while time.time() - t0 < timeout:
        row = {}
        for i in range(cl.a.nodes):
            try:
                c = cl.conn(i, 20)
                info = parse_info(c.cmd('INFO', 'multimaster'))
                dg = c.cmd('DEBUG', 'DIGEST')
                c.close()
                row[cl.names[i]] = {'mm_digest': info.get('mm_digest'), 'digest': dg, 'mm_status': info.get('mm_status'),
                                    'mm_ops_entries': info.get('mm_ops_entries'),
                                    'mm_pending_frames': info.get('mm_pending_frames'),
                                    'mm_divergence_detected': info.get('mm_divergence_detected')}
            except (OSError, ConnectionError) as e:
                row[cl.names[i]] = {'error': str(e)}
        last = row
        vals = list(row.values())
        okp = all('error' not in v for v in vals) and len({v['digest'] for v in vals}) == 1 and \
            len({v['mm_digest'] for v in vals}) == 1
        if okp:
            if good == 0:
                first = time.time() - t0
            good += 1
            if good >= need:
                return True, first, last
        else:
            good = 0
            first = None
        time.sleep(1.0)
    return False, None, last


def fmt(v, n=120):
    s = str(v)
    return s if len(s) <= n else s[:n] + '...(%d)' % len(s)


def num_expected(m, key, field=''):
    e = m.num.get((key, field), [0, 0, 0])
    return e[0], e[0] + e[2], e[0] + e[1]


def check_model(cl, model, a, kill_used):
    """Compare each node with the expected values of the model keys."""
    mism = []
    notes = []
    nm = a.model_keys
    hll_tol = a.hll_tol
    for i, nn in enumerate(cl.names):
        c = cl.conn(i, 120)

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
            if miss:
                add(key, 'missing elements', '%d acked' % len(acked), '%d missing, e.g. %s' % (len(miss), sorted(miss)[:5]),
                    -len(miss))
            if extra:
                add(key, 'unexpected elements', '%d acked' % len(acked), '%d extra, e.g. %s' % (len(extra), sorted(extra)[:5]),
                    len(extra))

        for k in range(nm):
            key = 'm:c:%d' % k
            r = c.cmd('GET', key)
            exp, lo, hi = num_expected(model, key)
            got = int(r) if r is not None else 0
            if not lo <= got <= hi:
                add(key, 'counter', exp if lo == hi else '%d..%d' % (lo, hi), got, got - exp)
            key = 'm:h:%d' % k
            r = c.cmd('HGETALL', key)
            h = {r[j]: int(r[j + 1]) for j in range(0, len(r), 2)}
            fl = {f for (kk, f) in model.num if kk == key}
            for f in sorted(fl | set(h)):
                exp, lo, hi = num_expected(model, key, f)
                got = h.get(f, 0)
                if not lo <= got <= hi:
                    add(key + ' ' + f, 'hash field', exp if lo == hi else '%d..%d' % (lo, hi), got, got - exp)
            key = 'm:s:%d' % k
            setcheck(key, c.cmd('SMEMBERS', key))
            key = 'm:l:%d' % k
            setcheck(key, c.cmd('LRANGE', key, 0, -1))
            key = 'm:z:%d' % k
            r = c.cmd('ZRANGE', key, 0, -1, 'WITHSCORES')
            z = {r[j]: float(r[j + 1]) for j in range(0, len(r), 2)}
            ms = {f for (kk, f) in model.num if kk == key}
            for f in sorted(ms | set(z)):
                exp, lo, hi = num_expected(model, key, f)
                got = z.get(f, 0.0)
                if not lo - 1e-9 <= got <= hi + 1e-9:
                    add(key + ' ' + f, 'zset member', exp if lo == hi else '%d..%d' % (lo, hi), got, got - exp)
            key = 'm:x:%d' % k
            ents = []
            last = '-'
            while True:
                part = c.cmd('XRANGE', key, last, '+', 'COUNT', 2000)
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
            key = 'm:p:%d' % k
            r = c.cmd('PFCOUNT', key)
            acked, maybe = model.sets.get(key, [set(), set()])
            exp = len(acked)
            if isinstance(r, RErr):
                add(key, 'hll', exp, r, '')
            else:
                tol = max(1.0, exp * hll_tol)
                hard_tol = max(1.0, exp * hll_tol * 2.5)
                if not exp - len(maybe) - tol <= r <= exp + len(maybe) + tol:
                    add(key, 'hll cardinality (%.2f%%)' % (100.0 * (r - exp) / exp if exp else 0), exp, r, r - exp,
                        hard=not (abs(r - exp) <= hard_tol + len(maybe)))
            key = 'm:a:%d' % k
            r = c.cmd('GET', key)
            toks = [x + ';' for x in (r or '').split(';') if x]
            setcheck(key, toks)
        c.close()
    return mism, notes


def hash_items(c, key):
    """Return the sorted (field, value) pairs of a hash. A field with a TTL gets '@<expire time in ms>' after the value."""
    r = c.cmd('HGETALL', key)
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
    if typ == 'string':
        return fmt(c.cmd('GET', key), 200)
    if typ == 'list':
        return c.cmd('LRANGE', key, 0, 19)
    if typ == 'set':
        return sorted(c.cmd('SMEMBERS', key))[:20]
    if typ == 'zset':
        return c.cmd('ZRANGE', key, 0, 19, 'WITHSCORES')
    if typ == 'hash':
        return hash_items(c, key)[:20]
    if typ == 'pathhash':
        return path_items(c, key)[:20]
    if typ == 'stream':
        return [c.cmd('XLEN', key), c.cmd('XRANGE', key, '-', '+', 'COUNT', 20)]
    return None


def full_elems(c, key, typ):
    if typ == 'set':
        return set(c.cmd('SMEMBERS', key))
    if typ == 'hash':
        return {'%s=%s' % x for x in hash_items(c, key)}
    if typ == 'pathhash':
        return {'%s|%s=%s' % x for x in path_items(c, key)}
    if typ == 'zset':
        r = c.cmd('ZRANGE', key, 0, -1, 'WITHSCORES')
        return {'%s=%s' % (r[j], r[j + 1]) for j in range(0, len(r), 2)}
    if typ == 'list':
        return collections.Counter(c.cmd('LRANGE', key, 0, -1))
    return None


def scan_all(c):
    keys = set()
    cur = '0'
    while True:
        r = c.cmd('SCAN', cur, 'COUNT', 1000)
        cur = r[0]
        keys.update(r[1])
        if cur == '0':
            return keys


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


def check_diff(cl, a):
    """Compare each key of each database that the run uses on all nodes. A key outside db 0 shows as '<db>/<key>'."""
    conns = [cl.conn(i, 300) for i in range(a.nodes)]
    counts = {nn: 0 for nn in cl.names}
    tot = {'total_keys': 0, 'diff_count': 0, 'only_on_some_nodes': 0, 'transient_resolved': 0, 'hll_cache_only': 0}
    out = []
    for db in range(NDB):
        for c in conns:
            c.cmd('SELECT', db)
        per = [scan_all(c) for c in conns]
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
    for c in conns:
        c.close()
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


def check_logs(cl, faults):
    """Find suspect lines in the node logs. A WATCHDOG line in a DEBUG SLEEP or kill window of that node is explained.
    A WATCHDOG line with rdbLoad in the main thread stack is a blocking RDB load (a full sync): the load serves events,
    but it does not reset the watchdog timer. It is counted apart, and the probes check the real stall. A WATCHDOG
    line with computeDatasetDigest in the main thread stack is the DEBUG DIGEST of the harness, and it is explained."""
    res = {}
    for i, nn in enumerate(cl.names):
        path = os.path.join(cl.dirs[i], 'log')
        cnt = {p: 0 for p in LOG_PATTERNS}
        first = {p: [] for p in LOG_PATTERNS}
        explained = 0
        in_load = 0
        own_digest = 0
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
                    if p == 'WATCHDOG':
                        main = main_thread_stack(lines, li)
                        if 'rdbLoad' in main:
                            in_load += 1
                            continue
                        if 'computeDatasetDigest' in main:
                            own_digest += 1
                            continue
                    cnt[p] += 1
                    if len(first[p]) < 3:
                        first[p].append(ln[:300])
        res[nn] = {'counts': cnt, 'first': first, 'watchdog_explained_by_fault': explained, 'watchdog_in_rdb_load': in_load,
                   'watchdog_in_harness_digest': own_digest,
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
    L.append('Model mismatches: %d' % len(S['model']['mismatches']))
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
            L.append('  %s: %s (watchdog explained by fault: %d, in an RDB load: %d, in a harness DEBUG DIGEST: %d)' % (
                nn, v['counts'], v['watchdog_explained_by_fault'], v['watchdog_in_rdb_load'],
                v['watchdog_in_harness_digest']))
            for p, ls in v['first'].items():
                for ln in ls:
                    L.append('      [%s] %s' % (p, ln))
    return '\n'.join(L) + '\n'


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
    p.add_argument('--faults', action='store_true')
    p.add_argument('--fault-interval', type=float, default=15.0)
    p.add_argument('--fault-kinds', default='kill,link,sleep,bgsave',
                   help='comma list of kill, link, sleep, bgsave, fullsync')
    p.add_argument('--prefill-mb', type=int, default=0, help='write about this many MB before the load')
    p.add_argument('--seed', type=int, default=None)
    p.add_argument('--keep', action='store_true', help='leave the nodes running at the end')
    p.add_argument('--server-args', default='', help='extra valkey-server arguments')
    p.add_argument('--out', default=os.path.join(HERE, 'runs'))
    a = p.parse_args(argv)
    if not a.src or not os.path.exists(os.path.join(a.src, 'valkey-server')):
        p.error('no valkey-server: give --src DIR or set VALKEY_SRC')
    if a.nodes is None:
        a.nodes = 2 if a.topology == 'pair' else 3
    if a.seed is None:
        a.seed = int(time.time()) % 100000
    bad = set(a.fault_kinds.split(',')) - {'kill', 'link', 'sleep', 'bgsave', 'fullsync'}
    if bad:
        p.error('unknown fault kinds: %s' % ','.join(sorted(bad)))
    if 'FLUSHALL' in a.only.upper().split(',') and a.model_ratio != 0:
        print('--only FLUSHALL: --model-ratio is set to 0', file=sys.stderr)
        a.model_ratio = 0.0
    return a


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
    run_dir = os.path.join(os.path.abspath(a.out), '%s-%s' % (stamp, a.topology))
    os.makedirs(os.path.join(run_dir, 'nodes'), exist_ok=True)
    cl = Cluster(a, run_dir)
    for i in range(a.nodes):
        if cl.alive(i):
            setup_error('port %d already in use by a running server' % cl.ports[i])
    cfg = {'topology': a.topology, 'nodes': a.nodes, 'duration': a.duration, 'workers': a.workers, 'depth': a.depth,
           'rate': a.rate, 'model_ratio': a.model_ratio, 'model_keys': a.model_keys, 'chaos_keys': a.chaos_keys,
           'chaos_ttl': a.chaos_ttl, 'slow_ms': a.slow_ms, 'seed': a.seed, 'faults': a.faults, 'src': a.src, 'hll_reads': a.hll_reads, 'only': a.only,
           'prefill_mb': a.prefill_mb, 'fault_kinds': a.fault_kinds}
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
        S['functions_replicated_at_start'] = load_functions(cl, cfg)
        if a.prefill_mb:
            prefill(cl, a)
            ok, first, _ = wait_converge(cl, max(a.converge_timeout, 300))
            plog('prefill convergence: %s' % ('%.1fs' % first if ok else 'NOT converged'))
        return run_load_and_checks(a, cl, cfg, S, run_dir)
    finally:
        if not a.keep:
            cl.stop_all()
            plog('nodes stopped')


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
    t_load_end = time.time()
    if faults:
        faults.join(90)
    flog = faults.log if faults else []
    pstop.set()
    for p in probers:
        p.join(5)
    sampler.join(10)
    plog('load stopped, waiting for convergence')
    kill_used = any(f['kind'] == 'kill' or f.get('killed') for f in flog)

    ok, first, last = wait_converge(cl, a.converge_timeout)
    conv_msg = 'NOT converged after %ds' % a.converge_timeout
    if ok:
        conv_msg = 'converged: first equal poll %.1fs after the wait began, 3 stable polls' % first
    S['convergence'] = {'ok': ok, 'seconds': first, 'msg': conv_msg, 'last': last}
    plog('convergence: %s' % conv_msg)
    if not ok:
        dc = {}
        for i, nn in enumerate(cl.names):
            try:
                c = cl.conn(i, 120)
                dc[nn] = fmt(c.cmd('DEBUG', 'MM-DIGEST-CHECK'), 300)
                c.close()
            except (OSError, ConnectionError) as e:
                dc[nn] = 'error %s' % e
        S['convergence']['mm_digest_check'] = dc
        plog('DEBUG MM-DIGEST-CHECK: %s' % dc)

    model = Model()
    calls = collections.Counter()
    for nn, r in results.items():
        model.merge(r['model'])
        calls.update(r['calls'])
    diff = check_diff(cl, a)
    plog('key diff done: %d keys, %d differ' % (diff['total_keys'], diff['diff_count']))
    S['diff'] = diff
    fok, flibs = check_functions(cl)
    S['functions'] = {'ok': fok, 'libs': flibs}
    plog('function check: %s' % ('equal' if fok else 'DIFFERENT %s' % flibs))
    mism, _ = check_model(cl, model, a, kill_used)
    hard = [m for m in mism if m['hard']]
    plog('model check done: %d mismatches (%d hard)' % (len(mism), len(hard)))
    S['model'] = {'mismatches': mism, 'keys': {'num': len(model.num), 'sets': len(model.sets)}}

    fin = {}
    for i, nn in enumerate(cl.names):
        c = cl.conn(i, 30)
        fin[nn] = {'dbsize': c.cmd('DBSIZE'), 'used_memory_human': parse_info(c.cmd('INFO', 'memory')).get('used_memory_human'),
                   'keyspace': {k: v.split(',')[0] for k, v in parse_info(c.cmd('INFO', 'keyspace')).items()}}
        c.close()
    S['final'] = fin
    logs = check_logs(cl, flog)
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
    chk['convergence'] = {'status': 'PASS' if ok else 'FAIL', 'msg': conv_msg}
    if not hard and not mism:
        chk['model'] = {'status': 'PASS', 'msg': 'all model keys match on all nodes'}
    elif not hard:
        chk['model'] = {'status': 'WARN', 'msg': '%d soft mismatches (HLL tolerance only)' % len(mism)}
    elif kill_used:
        chk['model'] = {'status': 'WARN', 'msg': '%d mismatches with kill -9 faults (acked writes not yet replicated can be lost)' % len(hard)}
    else:
        chk['model'] = {'status': 'FAIL', 'msg': '%d mismatches' % len(hard)}
    chk['key-diff'] = {'status': 'PASS' if diff['diff_count'] == 0 else 'FAIL',
                       'msg': '%d keys compared, %d differ, %d only on some nodes' % (diff['total_keys'], diff['diff_count'], diff['only_on_some_nodes'])}
    chk['functions'] = {'status': 'PASS' if fok else 'FAIL',
                        'msg': 'same libraries on all nodes: %s' % flibs if fok else 'libraries differ: %s' % flibs}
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
