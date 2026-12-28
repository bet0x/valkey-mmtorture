# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Soak mode: hours of sustained writes on all primaries of local nodes, with checks every 60 s.

  --topology mesh     n1, n2, n3: a closed 3-node MM mesh (ports BASE..BASE+2), r1: a plain replica of n1 (BASE+3).
                      n2 has appendonly yes.
  --topology cluster  two MM clusters A and B, 3 shards each with 1 replica each, linked as peer clusters
                      (multi-master-peers). A primaries BASE..BASE+2, A replicas BASE+3..BASE+5, B primaries
                      BASE+10..BASE+12, B replicas BASE+13..BASE+15. Cluster bus = port + 10000. a2 has appendonly yes.

Load: LOADERS processes for each primary (default 1), RATE ops/s for each primary in pipelines of DEPTH, a mixed
workload on keys that all primaries share (mesh: the same keys on all nodes; cluster: the same keys on a_i and b_i, the owners of the same slots), so LWW
conflicts happen. A probe connection sends one SET each 100 ms and measures its round trip.
Each 60 s (one tick): a sample of each node (INFO, LATENCY LATEST, new log lines) to samples.jsonl, and the checks:
  - each node answers, its process runs, no crash text in its log
  - mm_divergence_detected does not increase
  - no full sync and no merge after the setup (sync_full, MM merge counters, "Loading DB in memory" in the logs)
  - the replication offset of each node moves under load
  - the cluster roles do not change (no failover)
Each QUIESCE ticks: the load pauses, and the nodes must converge in QTIMEOUT s: no pending or waiting frames, equal
mm_digest (mesh: all MM nodes; cluster: a_i and b_i, each replica and its primary) and equal DEBUG DIGEST (mesh: all
nodes incl. the plain replica; cluster: a_i, b_i and their replicas). Then the load continues.
Benign events, one each EVENT_EVERY ticks in turn: BGSAVE (a node in turn), BGREWRITEAOF (the appendonly node), and a
kill of one MM link (a primary in turn). Mesh: the primary link of the node (CLIENT LIST TYPE master); it must come
back with a partial resync (PSYNC). Cluster: the forward link of the node to a peer cluster node, or the peer link that
a peer cluster node opened to it; the forward link must connect again and continue from its ACK position (frames get
ACKs again) without a merge or a full sync.
A hard failure (crash, divergence, full sync, no convergence, failover, stuck offset, a link that does not come back
with a partial resync) stops the soak; the nodes stay up (--keep-on-fail) for a look. At the end: a final convergence,
an idle GC window and the idle drain check (the GC counters of each node are 0 and the key clock maps are not larger
than the DB, else up to IDLE_RETRIES more idle windows; a residue that stays is an idle residue flag), the slope of
each memory metric over the last hours (after the warmup, as information), the growth check (a significant trend of
the 10 min block means after the warmup and a rise of the last hour against the first hour), summary.json,
summary.txt.
One progress line each 30 min.
"""
import argparse
import json
import multiprocessing
import os
import random
import re
import shlex
import signal
import subprocess
import sys
import threading
import time

from . import results
from .check import CRASH_RE, FULLSYNC_RE, PSYNC_BAD_RE, PSYNC_OK_RE, groups_equal, wait_converged
from .common import HOST, Conn, RErr, num, parse_info, pct, progress, slot_ranges, ts, key_slot
from .nodes import LocalNode, stop_nodes

mp = multiprocessing.get_context('fork')

MERGE_FIELDS = ('mm_first_contact_merges', 'mm_restart_merge_requests', 'mm_link_hole_merges', 'mm_cluster_merges',
                'mm_merge_push_requests', 'upstream_runtime_replay_fullsync_requests')
MEM_FIELDS = ('used_memory', 'used_memory_rss', 'mem_fragmentation_ratio', 'mem_replication_backlog',
              'mem_clients_slaves', 'mem_clients_normal', 'mvcc_key_clock_entries', 'mvcc_key_tie_break_entries',
              'mvcc_key_elems_entries', 'mm_list_keys', 'mm_list_ids', 'mm_list_tombstones', 'mm_ops_keys',
              'mm_ops_entries', 'rreplay_dedupe_entries', 'mm_pending_frames', 'upstream_runtime_replay_backlog',
              'upstream_runtime_replay_pending_frames', 'mm_repair_queue', 'mm_ref_waiting', 'mm_stream_last_ids',
              'mm_stream_group_clocks', 'mm_epoch_tracked', 'mm_epoch_keys', 'mm_epoch_windows', 'mvcc_gc_busy',
              'mm_flow_lag', 'mm_flow_holds', 'mm_flow_hold_ms', 'mm_flow_link_lag_ms', 'mm_flow_stalls',
              'mm_flow_postponed', 'mm_divergence_detected', 'mm_status', 'master_repl_offset',
              'slave_repl_offset', 'sync_full', 'sync_partial_ok', 'sync_partial_err', 'role', 'aof_rewrites',
              'rdb_bgsave_in_progress', 'rdb_last_bgsave_status', 'aof_last_bgrewrite_status', 'total_commands_processed',
              'mm_digest', 'connected_slaves', 'master_link_status', 'mm_link_turn_max_us', 'mm_link_iteration_max_us',
              'mm_cluster_moved_frames', 'mm_cluster_moved_rejected', 'mm_cluster_merge_failures',
              'mm_ops_lost', 'mvcc_type_conflicts', 'mm_isolated_rejected', 'mm_clock_skew_refused_writes',
              'mvcc_clock_ahead_frames', 'expired_keys', 'evicted_keys', 'db0') + MERGE_FIELDS
SLOPE_FIELDS = ('used_memory', 'used_memory_rss', 'mvcc_key_clock_entries', 'mvcc_key_tie_break_entries',
                'mvcc_key_elems_entries', 'mm_list_ids', 'mm_list_tombstones', 'mm_ops_entries', 'mm_ops_keys',
                'rreplay_dedupe_entries', 'mm_epoch_tracked', 'dbsize', 'mem_replication_backlog', 'mem_clients_slaves')
GROWTH_FIELDS = ('used_memory', 'mvcc_key_clock_entries', 'mvcc_key_elems_entries', 'mm_list_ids', 'mm_ops_entries',
                 'rreplay_dedupe_entries', 'dbsize')
GROWTH_MIN_PCT = 2.0
IDLE_ZERO_FIELDS = ('mm_ops_entries', 'mm_ops_keys', 'mvcc_key_elems_entries', 'mm_list_tombstones',
                    'mm_pending_frames')
IDLE_DBSIZE_FIELDS = ('mvcc_key_clock_entries', 'mvcc_key_tie_break_entries')
IDLE_RETRIES = 2
GROWTH_BLOCK_S = 600
GROWTH_T_CAP = 999.0
FAMILIES = {'s': 20000, 'a': 2000, 'r': 2000, 'b': 2000, 'c': 2000, 'f': 500, 'h': 2000, 'hc': 500, 'l': 1000,
            'st': 1000, 'z': 1000, 'x': 500}
AGG = ('a', 'r', 'b', 'c', 'h', 'l', 'st', 'z', 'x')
EVENT_KINDS = ('bgsave', 'bgrewriteaof', 'clientkill')


def keyspace_keys(info):
    """Return the number of keys in all DBs, from the dbN lines of INFO keyspace (DBSIZE counts db 0 only)."""
    total = 0
    for k, v in info.items():
        if k.startswith('db') and k[2:].isdigit():
            for part in v.split(','):
                if part.startswith('keys='):
                    total += int(part[5:])
    return total

class Gen:
    """Mixed workload on the keys of FAMILIES (each family has one data type, so no WRONGTYPE). only: a set of op
    names (the tools use it to run a part of the load)."""

    def __init__(self, node, keys, rng, cluster, only=None):
        self.node = node
        self.keys = keys
        self.rng = rng
        self.n = 0
        ops = [(self.get, 8), (self.set, 12), (self.setex, 3), (self.expire, 2), (self.persist, 1), (self.del_s, 3),
               (self.append, 4), (self.reset_a, 1), (self.setrange, 3), (self.setbit, 3), (self.incr, 3),
               (self.incrby, 2), (self.decr, 1), (self.incrbyfloat, 1), (self.hset, 5), (self.hset_multi, 1),
               (self.hdel, 3), (self.hincrby, 2), (self.lpush, 3), (self.rpush, 2), (self.lpop, 2), (self.rpop, 1),
               (self.ltrim, 1), (self.sadd, 4), (self.srem, 3), (self.zadd, 4), (self.zincrby, 1), (self.zrem, 3),
               (self.xadd, 3), (self.xtrim, 1), (self.del_any, 2), (self.expire_any, 1)]
        if not cluster:
            ops.append((self.mset, 1))
        if only:
            ops += [(self.del_l, 1), (self.expire_l, 1), (self.del_hz, 1), (self.expire_hz, 1), (self.del_str, 1),
                    (self.del_x, 1), (self.expire_x, 1), (self.expire_str, 1)]
            ops = [(fn, w) for fn, w in ops if fn.__name__ in only]
        self.table = []
        for fn, w in ops:
            self.table += [fn] * w

    def k(self, fam):
        return 'soak:%s:%d' % (fam, self.rng.choice(self.keys[fam]))

    def val(self, lo=8, hi=120):
        self.n += 1
        return '%s-%d-%s' % (self.node, self.n, 'v' * self.rng.randint(lo, hi))

    def get(self):
        return ('GET', self.k('s'))

    def set(self):
        return ('SET', self.k('s'), self.val())

    def setex(self):
        return ('SET', self.k('s'), self.val(), 'EX', self.rng.randint(2, 10))

    def expire(self):
        return ('EXPIRE', self.k('s'), self.rng.randint(2, 10))

    def persist(self):
        return ('PERSIST', self.k('s'))

    def del_s(self):
        return ('DEL', self.k('s'))

    def mset(self):
        return ('MSET', self.k('s'), self.val(), self.k('s'), self.val(), self.k('s'), self.val())

    def append(self):
        return ('APPEND', self.k('a'), self.val(4, 20))

    def reset_a(self):
        return ('SET', self.k('a'), '')

    def setrange(self):
        return ('SETRANGE', self.k('r'), self.rng.randint(0, 1000), 'x%dy' % self.rng.randint(0, 999999))

    def setbit(self):
        return ('SETBIT', self.k('b'), self.rng.randint(0, 8191), self.rng.randint(0, 1))

    def incr(self):
        return ('INCR', self.k('c'))

    def incrby(self):
        return ('INCRBY', self.k('c'), self.rng.randint(-50, 50))

    def decr(self):
        return ('DECR', self.k('c'))

    def incrbyfloat(self):
        return ('INCRBYFLOAT', self.k('f'), '%.2f' % self.rng.uniform(-5, 5))

    def hset(self):
        return ('HSET', self.k('h'), 'f%d' % self.rng.randint(0, 49), self.val(4, 40))

    def hset_multi(self):
        k = self.k('h')
        a = ['HSET', k]
        for _ in range(3):
            a += ['f%d' % self.rng.randint(0, 49), self.val(4, 40)]
        return tuple(a)

    def hdel(self):
        return ('HDEL', self.k('h'), 'f%d' % self.rng.randint(0, 49))

    def hincrby(self):
        return ('HINCRBY', self.k('hc'), 'n%d' % self.rng.randint(0, 19), self.rng.randint(-10, 10))

    def lpush(self):
        return ('LPUSH', self.k('l'), self.val(4, 30))

    def rpush(self):
        return ('RPUSH', self.k('l'), self.val(4, 30), self.val(4, 30))

    def lpop(self):
        return ('LPOP', self.k('l'))

    def rpop(self):
        return ('RPOP', self.k('l'))

    def ltrim(self):
        return ('LTRIM', self.k('l'), 0, 49)

    def sadd(self):
        return ('SADD', self.k('st'), 'm%d' % self.rng.randint(0, 99))

    def srem(self):
        return ('SREM', self.k('st'), 'm%d' % self.rng.randint(0, 99))

    def zadd(self):
        return ('ZADD', self.k('z'), self.rng.randint(0, 100000), 'm%d' % self.rng.randint(0, 99))

    def zincrby(self):
        return ('ZINCRBY', self.k('z'), self.rng.randint(1, 10), 'm%d' % self.rng.randint(0, 99))

    def zrem(self):
        return ('ZREM', self.k('z'), 'm%d' % self.rng.randint(0, 99))

    def xadd(self):
        return ('XADD', self.k('x'), 'MAXLEN', '~', 100, '*', 'f', self.val(4, 30))

    def xtrim(self):
        return ('XTRIM', self.k('x'), 'MAXLEN', 50)

    def del_any(self):
        return ('DEL', self.k(self.rng.choice(AGG)))

    def expire_any(self):
        return ('EXPIRE', self.k(self.rng.choice(('h', 'st', 'z', 'l'))), self.rng.randint(5, 10))

    def del_l(self):
        return ('DEL', self.k('l'))

    def expire_l(self):
        return ('EXPIRE', self.k('l'), self.rng.randint(5, 10))

    def del_hz(self):
        return ('DEL', self.k(self.rng.choice(('h', 'st', 'z'))))

    def expire_hz(self):
        return ('EXPIRE', self.k(self.rng.choice(('h', 'st', 'z'))), self.rng.randint(5, 10))

    def del_str(self):
        return ('DEL', self.k(self.rng.choice(('a', 'r', 'b', 'c'))))

    def expire_str(self):
        return ('EXPIRE', self.k(self.rng.choice(('a', 'r', 'b', 'c'))), self.rng.randint(5, 10))

    def del_x(self):
        return ('DEL', self.k('x'))

    def expire_x(self):
        return ('EXPIRE', self.k('x'), self.rng.randint(5, 10))

    def next(self):
        return self.rng.choice(self.table)()


def owned_keys(topology, primaries):
    """The key indexes of each family that each primary writes: all keys in a mesh; in a cluster the keys of the slots
    of shard i for a_i and b_i."""
    if topology == 'mesh':
        allk = {f: list(range(n)) for f, n in FAMILIES.items()}
        return {p: allk for p in primaries}
    keys = {}
    for j, (lo, hi) in enumerate(slot_ranges(3)):
        ks = {f: [i for i in range(n) if lo <= key_slot('soak:%s:%d' % (f, i)) <= hi] for f, n in FAMILIES.items()}
        keys['a%d' % (j + 1)] = ks
        keys['b%d' % (j + 1)] = ks
    return keys


def loader_main(node, port, keys, rate, depth, seed, cluster, out_path, stop, pause, paused, only=None):
    """One load process for one primary: pipelines at a fixed rate, a probe thread, a stats line each 60 s."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    rng = random.Random(seed)
    gen = Gen(node, keys, rng, cluster, only)
    lock = threading.Lock()
    st = {'ops': 0, 'errors': {}, 'batch': [], 'probe': [], 'conn_errors': 0}
    probe_paused = threading.Event()

    def err(msg):
        p = msg.split(' ')[0] + ' ' + ' '.join(msg.split(' ')[1:4])
        with lock:
            st['errors'][p] = st['errors'].get(p, 0) + 1

    def probe():
        prng = random.Random(seed + 1)
        c = None
        while not stop.is_set():
            if pause.is_set():
                probe_paused.set()
                time.sleep(0.05)
                continue
            probe_paused.clear()
            try:
                if c is None:
                    c = Conn(HOST, port)
                k = 'soak:s:%d' % prng.choice(keys['s'])
                t0 = time.perf_counter()
                r = c.cmd('SET', k, 'probe-%s-%d' % (node, prng.randint(0, 1 << 30)))
                dt = (time.perf_counter() - t0) * 1000
                with lock:
                    st['probe'].append(dt)
                if isinstance(r, RErr):
                    err(r)
            except (OSError, ConnectionError) as e:
                with lock:
                    st['conn_errors'] += 1
                err('CONN %s' % e)
                c = None
                time.sleep(1)
            time.sleep(0.1)
        probe_paused.set()

    pt = threading.Thread(target=probe, daemon=True)
    pt.start()
    c = None
    interval = depth / float(rate)
    nxt = time.monotonic()
    last_flush = time.time()
    with open(out_path, 'a') as out:
        while not stop.is_set():
            now = time.time()
            if now - last_flush >= 60:
                with lock:
                    rec = {'t': now, 'node': node, 'ops': st['ops'], 'errors': st['errors'],
                           'conn_errors': st['conn_errors'], 'batches': len(st['batch']),
                           'secs': now - last_flush, 'wait_s': sum(st['batch']) / 1000,
                           'batch_p50': pct(st['batch'], 0.5), 'batch_p99': pct(st['batch'], 0.99),
                           'batch_max': max(st['batch']) if st['batch'] else 0, 'probes': len(st['probe']),
                           'probe_p50': pct(st['probe'], 0.5), 'probe_p99': pct(st['probe'], 0.99),
                           'probe_max': max(st['probe']) if st['probe'] else 0}
                    st.update({'ops': 0, 'errors': {}, 'batch': [], 'probe': [], 'conn_errors': 0})
                out.write(json.dumps(rec) + '\n')
                out.flush()
                last_flush = now
            if pause.is_set():
                if probe_paused.is_set():
                    paused.value = 1
                time.sleep(0.02)
                nxt = time.monotonic()
                continue
            paused.value = 0
            try:
                if c is None:
                    c = Conn(HOST, port)
                cmds = [gen.next() for _ in range(depth)]
                t0 = time.perf_counter()
                res = c.pipe(cmds)
                dt = (time.perf_counter() - t0) * 1000
                with lock:
                    st['ops'] += depth
                    st['batch'].append(dt)
                for r in res:
                    if isinstance(r, RErr):
                        err(r)
            except (OSError, ConnectionError) as e:
                with lock:
                    st['conn_errors'] += 1
                err('CONN %s' % e)
                c = None
                time.sleep(1)
                nxt = time.monotonic()
            nxt += interval
            d = nxt - time.monotonic()
            if d > 0:
                time.sleep(d)
            elif d < -1:
                nxt = time.monotonic()
    paused.value = 1


def server_args(port, node_dir, aof=False, cluster=False, mm=True, extra=''):
    """The server arguments of a soak node (also used by the tools)."""
    a = ['--port', port, '--bind', HOST, '--protected-mode', 'no', '--dir', node_dir, '--pidfile',
         os.path.join(node_dir, 'pid'), '--logfile', os.path.join(node_dir, 'log'), '--daemonize', 'yes', '--save', '',
         '--appendonly', 'yes' if aof else 'no', '--enable-debug-command', 'yes', '--latency-monitor-threshold', '25',
         '--repl-diskless-sync-delay', '0', '--repl-backlog-size', '64mb']
    if mm:
        a += ['--active-replica', 'yes', '--multi-master', 'yes', '--replica-read-only', 'no']
    else:
        a += ['--replica-read-only', 'yes']
    if cluster:
        a += ['--cluster-enabled', 'yes', '--cluster-config-file', 'nodes.conf', '--cluster-node-timeout', '5000']
    if extra:
        a += extra.split()
    return a


class Node(LocalNode):
    """A soak node: a LocalNode with a command connection and a reader of its new log lines."""

    def __init__(self, name, port, run_dir, role, src, aof=False, cluster=False, mm=True, extra=''):
        d = os.path.join(run_dir, 'nodes', name)
        super().__init__(name, port, d, os.path.join(src, 'valkey-server'),
                         server_args(port, d, aof, cluster, mm, extra))
        self.role, self.aof, self.cluster, self.mm = role, aof, cluster, mm
        self.log_pos = 0
        self.c = None

    def start(self, node_wait=300, log=print):
        super().start(node_wait, log)
        self.c = Conn(HOST, self.port)
        return self.pid

    def cmd(self, *a):
        if self.c is None:
            self.c = Conn(HOST, self.port)
        try:
            return self.c.cmd(*a)
        except (OSError, ConnectionError):
            self.c.close()
            self.c = None
            raise

    def info(self, section='everything'):
        return parse_info(self.cmd('INFO', section))

    def alive(self):
        return self.running()

    def log_size(self):
        try:
            return os.path.getsize(self.log)
        except OSError:
            return 0

    def read_log(self, pos):
        """Return the log lines from byte pos on, without a change of the position of new_log()."""
        try:
            with open(self.log, 'rb') as f:
                f.seek(pos)
                return f.read().decode('latin-1', 'replace').splitlines()
        except OSError:
            return []

    def new_log(self):
        try:
            with open(self.log, 'rb') as f:
                f.seek(self.log_pos)
                data = f.read()
                self.log_pos += len(data)
            return data.decode('latin-1', 'replace').splitlines()
        except OSError:
            return []


class Fail(Exception):
    pass


def parse_clients(text):
    """Return the lines of CLIENT LIST as dicts of their fields."""
    out = []
    for ln in (text or '').splitlines():
        if ln.strip():
            out.append(dict(kv.split('=', 1) for kv in ln.split() if '=' in kv))
    return out


def upstream_links(info):
    """Return the master_<n> entries of INFO multimaster as dicts (host, port, state, replay_last_acked, ...)."""
    out = []
    for k, v in info.items():
        if re.match(r'master_\d+$', k):
            d = dict(kv.split('=', 1) for kv in v.split(',') if '=' in kv)
            d['_name'] = k
            out.append(d)
    return out


class Soak:
    def __init__(self, a):
        self.a = a
        self.topo = a.topology
        stamp = time.strftime('%Y%m%d-%H%M%S')
        self.run = os.path.join(a.out, '%s-soak-%s%s' % (stamp, a.topology, '-' + a.tag if a.tag else ''))
        os.makedirs(self.run, exist_ok=True)
        self.nodes = {}
        b = a.base_port
        mk = lambda n, port, role, **kw: Node(n, port, self.run, role, a.src, extra=a.server_args, **kw)
        if self.topo == 'mesh':
            for i in range(3):
                n = 'n%d' % (i + 1)
                self.nodes[n] = mk(n, b + i, 'mm', aof=(i == 1 and not a.no_aof))
            self.nodes['r1'] = mk('r1', b + 3, 'replica', mm=False)
            self.primaries = ['n1', 'n2', 'n3']
            self.replica_of = {'r1': 'n1'}
            self.pairs = []
        else:
            for cl, off in (('a', 0), ('b', 10)):
                for i in range(3):
                    self.nodes['%s%d' % (cl, i + 1)] = mk('%s%d' % (cl, i + 1), b + off + i, 'primary',
                                                          aof=(cl == 'a' and i == 1 and not a.no_aof), cluster=True)
                    self.nodes['%s%dr' % (cl, i + 1)] = mk('%s%dr' % (cl, i + 1), b + off + 3 + i, 'replica',
                                                           cluster=True)
            self.primaries = ['a1', 'a2', 'a3', 'b1', 'b2', 'b3']
            self.replica_of = {'%s%dr' % (cl, i): '%s%d' % (cl, i) for cl in 'ab' for i in (1, 2, 3)}
            self.pairs = [('a%d' % i, 'b%d' % i) for i in (1, 2, 3)]
        self.aof_node = 'n2' if self.topo == 'mesh' else 'a2'
        self.samples = open(os.path.join(self.run, 'samples.jsonl'), 'a')
        self.events = open(os.path.join(self.run, 'events.log'), 'a')
        self.base = {}
        self.prev = {}
        self.warnings = []
        self.fail = None
        self.quiesce = []
        self.lat_max = {}
        self.procs = []
        self.history = []
        self.tick = 0
        self.stuck = {}
        self.link_kills = []
        self.mons = []
        self.t_start = None

    def ev(self, msg):
        line = '%s %s' % (ts(), msg)
        self.events.write(line + '\n')
        self.events.flush()
        print('[soak %s] %s' % (self.topo, line), flush=True)

    def setup(self):
        for n in self.nodes.values():
            n.start(self.a.node_wait, self.ev)
        self.ev('started %d nodes: %s' % (len(self.nodes), ' '.join('%s:%d' % (n.name, n.port)
                                                                  for n in self.nodes.values())))
        if self.topo == 'mesh':
            for x in self.primaries:
                for y in self.primaries:
                    if x != y:
                        r = self.nodes[x].cmd('REPLICAOF', 'ADD', HOST, self.nodes[y].port)
                        assert r == 'OK', r
            self.nodes['r1'].cmd('REPLICAOF', HOST, self.nodes['n1'].port)
            self.wait(120, lambda: all(self.nodes[p].info('multimaster').get('mm_synced') == '1'
                                       for p in self.primaries), 'mesh synced')
            self.wait(60, lambda: self.nodes['r1'].info('replication').get('master_link_status') == 'up', 'r1 up')
        else:
            for cl in ('a', 'b'):
                names = ['%s%d' % (cl, i) for i in (1, 2, 3)] + ['%s%dr' % (cl, i) for i in (1, 2, 3)]
                for e, n in enumerate(names):
                    self.nodes[n].cmd('CLUSTER', 'SET-CONFIG-EPOCH', e + 1)
                for n in names[1:]:
                    self.nodes[names[0]].cmd('CLUSTER', 'MEET', HOST, self.nodes[n].port)
                for j, (start, end) in enumerate(slot_ranges(3)):
                    r = self.nodes[names[j]].cmd('CLUSTER', 'ADDSLOTSRANGE', start, end)
                    assert r == 'OK', r

                def ok(names=names):
                    for n in names:
                        ci = parse_info(self.nodes[n].cmd('CLUSTER', 'INFO'))
                        if ci.get('cluster_state') != 'ok' or ci.get('cluster_known_nodes') != '6':
                            return False
                    return True
                self.wait(60, ok, 'cluster %s ok' % cl)
                for i in (1, 2, 3):
                    pid = self.nodes['%s%d' % (cl, i)].cmd('CLUSTER', 'MYID')
                    self.wait(30, lambda r='%s%dr' % (cl, i), p=pid: self.nodes[r].cmd('CLUSTER', 'REPLICATE', p)
                              == 'OK', 'replicate')
            for r in self.replica_of:
                self.wait(60, lambda r=r: self.nodes[r].info('replication').get('master_link_status') == 'up',
                          '%s up' % r)
            for n in self.nodes.values():
                seed = self.nodes['b1' if n.name.startswith('a') else 'a1'].port
                r = n.cmd('CONFIG', 'SET', 'multi-master-peers', '%s:%d' % (HOST, seed))
                assert r == 'OK', r

            def peers():
                for p in self.primaries:
                    mm = self.nodes[p].info('multimaster').get('mm_cluster_peer0', '')
                    if 'state=ok' not in mm:
                        return False
                return True
            self.wait(90, peers, 'peer maps ok')
        keys = owned_keys(self.topo, self.primaries)
        for p in self.primaries:
            for i in keys[p]['s'][:20]:
                self.nodes[p].cmd('SET', 'soak:s:%d' % i, 'seed-%s' % p)
        time.sleep(5)
        ok, el, why = self.converge(180)
        if not ok:
            raise Fail('setup did not converge: %s' % why)
        time.sleep(5)
        self.baseline()
        self.ev('setup done, converged in %.1f s' % el)

    def wait(self, t, fn, what):
        t0 = time.time()
        while time.time() - t0 < t:
            try:
                if fn():
                    return
            except (OSError, ConnectionError):
                pass
            time.sleep(0.5)
        raise Fail('timeout: %s' % what)

    def fullsync_count(self, info):
        return num(info.get('sync_full')) + sum(num(info.get(f)) for f in MERGE_FIELDS)

    def baseline(self):
        for n in self.nodes.values():
            info = n.info()
            self.base[n.name] = {'fullsync': self.fullsync_count(info),
                                 'divergence': num(info.get('mm_divergence_detected')),
                                 'role': info.get('role'), 'log_fullsync': 0}
            n.new_log()
            self.prev[n.name] = info

    def digests(self, names, field='mm_digest'):
        out = {}
        for n in names:
            if field == 'debug':
                out[n] = self.nodes[n].cmd('DEBUG', 'DIGEST')
            else:
                out[n] = self.nodes[n].info('multimaster').get(field)
        return out

    def waiting(self, name):
        info = self.nodes[name].info('multimaster')
        w = num(info.get('mm_pending_frames'))
        for k, v in info.items():
            if k.startswith('mm_cluster_peer'):
                m = re.search(r'waiting_frames=(\d+)', v)
                if m:
                    w += int(m.group(1))
        return w

    def converge_once(self):
        """One convergence poll: no waiting frames on the MM nodes, then equal mm_digest and DEBUG DIGEST in the groups
        of the topology (mesh: all; cluster: a_i = b_i, and each replica = its primary)."""
        mmn = self.primaries
        w = {p: self.waiting(p) for p in mmn}
        if any(w.values()):
            return False, 'waiting frames %s' % w
        d = self.digests(mmn)
        dd = self.digests(list(self.nodes), 'debug')
        if self.topo == 'mesh':
            ok, why = groups_equal(d, [mmn], 'mm_digest')
            if not ok:
                return False, 'mm_digest %s' % d
            ok, why = groups_equal(dd, [list(self.nodes)], 'DEBUG DIGEST')
            if not ok:
                return False, 'DEBUG DIGEST %s' % dd
            return True, 'mm_digest %s debug %s' % (d['n1'], dd['n1'])
        for x, y in self.pairs:
            ok, why = groups_equal(d, [[x, y]], 'mm_digest')
            if not ok:
                return False, why
            ok, why = groups_equal(dd, [[x, y]], 'DEBUG DIGEST')
            if not ok:
                return False, why
        for r, p in self.replica_of.items():
            if dd[r] != dd[p]:
                return False, 'DEBUG DIGEST replica %s=%s primary %s=%s' % (r, dd[r], p, dd[p])
        return True, ' '.join('%s=%s/%s' % (x, d[x], dd[x][:12]) for x, _ in self.pairs)

    def converge(self, timeout):
        r = wait_converged(self.converge_once, timeout, need=1, step=0.5)
        return r['ok'], r['secs'], r['detail']

    def start_load(self):
        keys = owned_keys(self.topo, self.primaries)
        if self.a.monitor:
            for n in self.nodes.values():
                cmd = '%s -p %d MONITOR | grep --line-buffered -F %s > %s' % (
                    os.path.join(self.a.src, 'valkey-cli'), n.port, shlex.quote(self.a.monitor),
                    os.path.join(self.run, 'monitor-%s.txt' % n.name))
                self.mons.append(subprocess.Popen(cmd, shell=True, start_new_session=True))
        self.stop_ev = mp.Event()
        self.pause_ev = mp.Event()
        self.paused = {}
        for i, p in enumerate(self.primaries):
            for k in range(self.a.loaders):
                v = mp.Value('i', 0)
                pr = mp.Process(target=loader_main, args=(p, self.nodes[p].port, keys[p],
                                                          self.a.rate / self.a.loaders, self.a.depth,
                                                          self.a.seed + i * 1000 + k * 10, self.topo == 'cluster',
                                                          os.path.join(self.run, 'load-%s.jsonl' % p), self.stop_ev,
                                                          self.pause_ev, v), daemon=True)
                pr.start()
                self.procs.append(pr)
                self.paused[p, k] = v
        self.ev('load started: %d loaders, %d ops/s for each primary, depth %d' % (len(self.procs), self.a.rate,
                                                                                   self.a.depth))

    def pause_load(self):
        self.pause_ev.set()
        t0 = time.time()
        while time.time() - t0 < 30:
            if all(v.value == 1 for v in self.paused.values()):
                return
            time.sleep(0.02)
        raise Fail('the loaders did not pause')

    def resume_load(self):
        self.pause_ev.clear()

    def stop_load(self):
        self.stop_ev.set()
        for p in self.procs:
            p.join(10)
            if p.is_alive():
                p.kill()

    def check_logs(self, name, lines):
        for ln in lines:
            if CRASH_RE.search(ln):
                raise Fail('%s log: %s' % (name, ln.strip()))
            if FULLSYNC_RE.search(ln):
                self.base[name]['log_fullsync'] += 1
                self.ev('FULLSYNC in log of %s: %s' % (name, ln.strip()))
            parts = ln.split(' ', 6)
            if len(parts) >= 6 and parts[5] == '#':
                self.warnings.append('%s %s' % (name, ln.strip()))
                self.ev('WARNING %s: %s' % (name, ln.strip()))

    def sample(self, loaded):
        rows = {}
        now = time.time()
        for n in self.nodes.values():
            if not n.alive():
                raise Fail('%s: process %s is gone' % (n.name, n.pid))
            try:
                info = n.info()
                lat = n.cmd('LATENCY', 'LATEST')
                dbsize = keyspace_keys(info)
            except (OSError, ConnectionError) as e:
                raise Fail('%s: no answer: %s' % (n.name, e))
            self.check_logs(n.name, n.new_log())
            row = {k: info.get(k) for k in MEM_FIELDS}
            row['dbsize'] = dbsize
            row['latency'] = {e[0]: [e[2], e[3]] for e in (lat or [])}
            for e, cur, mx in [(e[0], e[2], e[3]) for e in (lat or [])]:
                self.lat_max[e] = max(self.lat_max.get(e, 0), mx)
            row['cluster_peer'] = info.get('mm_cluster_peer0')
            rows[n.name] = row
            b = self.base[n.name]
            fs = self.fullsync_count(info) - b['fullsync']
            if fs or b['log_fullsync']:
                raise Fail('%s: full sync or merge after the setup (counters +%d, log %d)' %
                           (n.name, fs, b['log_fullsync']))
            dv = num(info.get('mm_divergence_detected')) - b['divergence']
            if dv:
                raise Fail('%s: mm_divergence_detected +%d' % (n.name, dv))
            if info.get('role') != b['role']:
                raise Fail('%s: role %s -> %s (failover)' % (n.name, b['role'], info.get('role')))
            if loaded:
                key = 'master_repl_offset'
                if num(info.get(key)) <= num(self.prev[n.name].get(key)):
                    self.stuck[n.name] = self.stuck.get(n.name, 0) + 1
                    if self.stuck[n.name] >= 2:
                        raise Fail('%s: %s does not move under load (%s)' % (n.name, key, info.get(key)))
                else:
                    self.stuck[n.name] = 0
                if n.mm and self.topo == 'mesh' or n.role == 'primary':
                    for k, v in info.items():
                        if re.match(r'master_\d+$', k) and 'state=up' not in v:
                            self.ev('link not up on %s: %s' % (n.name, v[:120]))
            self.prev[n.name] = info
        rec = {'t': now, 'tick': self.tick, 'loaded': loaded, 'nodes': rows}
        self.samples.write(json.dumps(rec) + '\n')
        self.samples.flush()
        self.history.append(rec)
        return rec

    def quiesce_check(self):
        self.pause_load()
        ok, el, why = self.converge(self.a.qtimeout)
        self.quiesce.append({'t': time.time(), 'tick': self.tick, 'ok': ok, 'secs': round(el, 2), 'detail': why})
        self.ev('quiesce %d: %s in %.1f s: %s' % (len(self.quiesce), 'converged' if ok else 'NOT CONVERGED', el, why))
        if not ok:
            raise Fail('no convergence in %d s after a pause of the load: %s' % (self.a.qtimeout, why))
        self.resume_load()

    def event_kinds(self):
        kinds = [x for x in EVENT_KINDS if x in self.a.events.split(',')]
        if self.a.no_aof and 'bgrewriteaof' in kinds:
            kinds.remove('bgrewriteaof')
        return kinds

    def event(self, k):
        kinds = self.event_kinds()
        if not kinds:
            return
        kind = kinds[k % len(kinds)]
        j = k // len(kinds)
        names = list(self.nodes)
        if kind == 'bgsave':
            n = names[j % len(names)]
            self.ev('event BGSAVE on %s: %s' % (n, self.nodes[n].cmd('BGSAVE')))
        elif kind == 'bgrewriteaof':
            self.ev('event BGREWRITEAOF on %s: %s' % (self.aof_node, self.nodes[self.aof_node].cmd('BGREWRITEAOF')))
        elif self.topo == 'mesh':
            self.kill_primary_link(self.primaries[j % len(self.primaries)], j)
        else:
            P = len(self.primaries)
            self.kill_cluster_link(self.primaries[j % P], j + j // P)

    def peer_by_port(self, port):
        return next((n for n in self.nodes.values() if n.port == int(port)), None)

    def kill_primary_link(self, n, j):
        """Mesh: kill the primary link of node n (CLIENT LIST TYPE master). Then wait until the link is up again with a
        partial resync: the node logs a successful partial resynchronization and no 'not possible' line, its
        master_link_status is up, and the primary link in CLIENT LIST is a new connection (a new local address: the
        cached primary client keeps its ID after a PSYNC). A full sync fails at the next tick."""
        node = self.nodes[n]
        links = parse_clients(node.cmd('CLIENT', 'LIST', 'TYPE', 'master'))
        if not links:
            self.ev('event CLIENT KILL on %s: no master-type link' % n)
            return
        l = links[j % len(links)]
        pos = node.log_size()
        t0 = time.time()
        self.ev('event CLIENT KILL on %s of the peer link to %s: %s' % (n, l['addr'], node.cmd(
            'CLIENT', 'KILL', 'ID', l['id'])))
        rec = {'t': t0, 'node': n, 'kind': 'primary', 'addr': l['addr'], 'id': l['id']}

        def back():
            new = [x for x in parse_clients(node.cmd('CLIENT', 'LIST', 'TYPE', 'master'))
                   if (x['id'], x.get('laddr')) != (l['id'], l.get('laddr'))]
            lines = node.read_log(pos)
            bad = [x for x in lines if PSYNC_BAD_RE.search(x)]
            if bad:
                raise Fail('%s: the primary link to %s did not continue with a partial resync: %s' % (
                    n, l['addr'], bad[0].strip()))
            okl = [x for x in lines if PSYNC_OK_RE.search(x)]
            up = node.info('replication').get('master_link_status') == 'up'
            return bool(new and okl and up), (new[0]['addr'] if new else None)
        self.wait_link(rec, back)

    def cluster_links(self, n):
        """Cluster: the MM link clients of primary n, in the order of its master_<i> entries: for each peer node, the
        forward link of n to it (an outgoing client to the address of the peer) and the peer link of the peer to n (an
        incoming client whose address is the local address of the forward link of the peer to n)."""
        node = self.nodes[n]
        mine = parse_clients(node.cmd('CLIENT', 'LIST'))
        out = []
        for up in upstream_links(node.info('multimaster')):
            peer = self.peer_by_port(up.get('port', 0))
            if peer is None:
                continue
            paddr = '%s:%d' % (up.get('host'), peer.port)
            fwd = [c for c in mine if c.get('addr') == paddr]
            if fwd:
                out.append({'kind': 'forward', 'peer': peer.name, 'client': fwd[0], 'owner': n, 'target': peer.name})
            theirs = parse_clients(peer.cmd('CLIENT', 'LIST'))
            pf = [c for c in theirs if c.get('addr') == '%s:%d' % (HOST, node.port)]
            if pf:
                pin = [c for c in mine if c.get('addr') == pf[0].get('laddr')]
                if pin:
                    out.append({'kind': 'peer', 'peer': peer.name, 'client': pin[0], 'owner': peer.name,
                                'target': n, 'owner_client': pf[0]})
        return out

    def link_entry(self, owner, target):
        """The master_<i> entry of node owner for the node target."""
        tp = self.nodes[target].port
        for up in upstream_links(self.nodes[owner].info('multimaster')):
            if num(up.get('port')) == tp:
                return up
        return None

    def kill_cluster_link(self, n, j):
        """Cluster: kill one MM link client of primary n (CLIENT KILL ID): its forward link to a peer cluster node, or
        the peer link that the peer opened to it. Then wait until the forward link (of n, or of the peer) is up again
        as a new connection (another ID or local address) and its frames get ACKs again (replay_last_acked above its value before the kill), with no
        merge and no full sync on both nodes (a full sync or a merge also fails at the next tick)."""
        node = self.nodes[n]
        links = self.cluster_links(n)
        if not links:
            self.ev('event CLIENT KILL on %s: no MM link client' % n)
            return
        l = links[j % len(links)]
        owner, target = l['owner'], l['target']
        e0 = self.link_entry(owner, target) or {}
        acked0 = num(e0.get('replay_last_acked'))
        fs0 = {x: self.fullsync_count(self.nodes[x].info()) for x in (owner, target)}
        oc = l['client'] if l['kind'] == 'forward' else l['owner_client']
        old_conn = (oc['id'], oc.get('laddr'))
        t0 = time.time()
        self.ev('event CLIENT KILL on %s of the %s link %s %s (id %s): %s' % (
            n, l['kind'], 'to' if l['kind'] == 'forward' else 'from', l['peer'], l['client']['id'],
            node.cmd('CLIENT', 'KILL', 'ID', l['client']['id'])))
        rec = {'t': t0, 'node': n, 'kind': l['kind'], 'peer': l['peer'], 'id': l['client']['id'],
               'forward_of': owner, 'acked_before': acked0}

        def back():
            for x in (owner, target):
                d = self.fullsync_count(self.nodes[x].info()) - fs0[x]
                if d:
                    raise Fail('%s: the %s link %s-%s came back with a merge or a full sync (+%d)' % (
                        x, l['kind'], owner, target, d))
            e = self.link_entry(owner, target) or {}
            if num(e.get('replay_fullsync_requests')) > num(e0.get('replay_fullsync_requests')):
                raise Fail('%s: the forward link to %s asks for a full sync after the kill' % (owner, target))
            tp = self.nodes[target].port
            fw = [c for c in parse_clients(self.nodes[owner].cmd('CLIENT', 'LIST'))
                  if c.get('addr') == '%s:%d' % (HOST, tp) and (c['id'], c.get('laddr')) != old_conn]
            ok = e.get('state') == 'up' and bool(fw) and num(e.get('replay_last_acked')) > acked0
            return ok, 'acked %s' % e.get('replay_last_acked')
        self.wait_link(rec, back)

    def wait_link(self, rec, back):
        """Wait at most --link-timeout seconds until back() is true. Record the result; a link that does not come back
        fails the soak."""
        t0 = rec['t']
        detail = None
        while time.time() - t0 < self.a.link_timeout:
            try:
                ok, detail = back()
            except (OSError, ConnectionError) as e:
                ok, detail = False, str(e)
            if ok:
                rec['back_s'] = round(time.time() - t0, 2)
                rec['detail'] = detail
                self.link_kills.append(rec)
                self.ev('link %s of %s back with a partial resync in %.2f s (%s)' % (
                    rec['kind'], rec['node'], rec['back_s'], detail))
                return
            time.sleep(0.2)
        rec['back_s'] = None
        rec['detail'] = detail
        self.link_kills.append(rec)
        raise Fail('%s: the %s link (%s) did not come back with a partial resync in %d s: %s' % (
            rec['node'], rec['kind'], rec.get('addr') or rec.get('peer'), self.a.link_timeout, detail))

    def load_stats(self, since):
        tot = {'ops': 0, 'errors': {}, 'conn_errors': 0, 'batch_p99': 0, 'batch_max': 0, 'probe_p99': 0,
               'probe_max': 0}
        for p in self.primaries:
            path = os.path.join(self.run, 'load-%s.jsonl' % p)
            if not os.path.exists(path):
                continue
            with open(path) as f:
                for ln in f:
                    r = json.loads(ln)
                    if r['t'] < since:
                        continue
                    tot['ops'] += r['ops']
                    tot['conn_errors'] += r['conn_errors']
                    for e, c in r['errors'].items():
                        tot['errors'][e] = tot['errors'].get(e, 0) + c
                    for k in ('batch_p99', 'batch_max', 'probe_p99', 'probe_max'):
                        tot[k] = max(tot[k], r[k])
        return tot

    def summary_line(self, since):
        h = [r for r in self.history if r['t'] >= since] or self.history[-1:]
        last = self.history[-1]['nodes']
        ld = self.load_stats(since)
        mem = [num(last[n]['used_memory']) for n in last]
        clocks = [num(last[n]['mvcc_key_clock_entries']) for n in self.primaries]
        pend = max(num(r['nodes'][n].get('mm_pending_frames')) for r in h for n in self.primaries)
        q = [x for x in self.quiesce if x['t'] >= since]
        mmlat = {e: v for e, v in self.lat_max.items() if e.startswith('mm')}
        dig = q[-1]['detail'] if q else '-'
        el = time.time() - self.t_start
        lk = [x for x in self.link_kills if x['t'] >= since]
        return ('%s %dm: ops %.1fM (%.0f/s), quiesce %d/%d ok (max %.1f s), digests %s, used_memory %.1f-%.1f MB, '
                'key clocks %d-%d, pending max %d, full syncs 0, link kills %d (partial resync, max %.1f s), '
                'lat max %d ms (mm: %s), p99 batch %.1f probe %.1f ms (max %.0f), load errors %d, conn errors %d, '
                'warnings %d' % (
                    self.topo, el / 60, ld['ops'] / 1e6, ld['ops'] / max(1, time.time() - since), sum(x['ok'] for x in q),
                    len(q), max([x['secs'] for x in q] or [0]), dig[:160], min(mem) / 1e6, max(mem) / 1e6,
                    min(clocks), max(clocks), pend, len(lk), max([x['back_s'] or 0 for x in lk] or [0]),
                    max(self.lat_max.values() or [0]),
                    ','.join('%s=%d' % kv for kv in sorted(mmlat.items())) or '-', ld['batch_p99'], ld['probe_p99'],
                    max(ld['batch_max'], ld['probe_max']), sum(ld['errors'].values()), ld['conn_errors'],
                    len(self.warnings)))

    def slopes(self):
        return slopes(self.history, self.t_start, self.a.warmup, self.a.slope_window, list(self.nodes))

    def event_tick(self):
        """The tick of a period of --event-every ticks that runs the event (2 for the default 5)."""
        e = max(1, self.a.event_every)
        return min(2, e - 1)

    def run_soak(self):
        self.setup()
        self.t_start = time.time()
        self.start_load()
        last_sum = time.time()
        k_ev = 0
        end = self.t_start + self.a.duration
        progress('%s soak started: %d nodes, %d loaders x %d ops/s, duration %d s, run %s' % (
            self.topo, len(self.nodes), len(self.primaries), self.a.rate, self.a.duration, self.run))
        while time.time() < end:
            nxt = self.t_start + (self.tick + 1) * 60
            while time.time() < min(nxt, end):
                time.sleep(1)
                for p in self.procs:
                    if not p.is_alive():
                        raise Fail('a load process stopped')
            self.tick += 1
            self.sample(True)
            if self.tick % self.a.quiesce == 0:
                self.quiesce_check()
            elif self.tick % max(1, self.a.event_every) == self.event_tick():
                self.event(k_ev)
                k_ev += 1
            if time.time() - last_sum >= self.a.summary_every:
                line = self.summary_line(last_sum)
                progress(line)
                self.ev('SUMMARY ' + line)
                last_sum = time.time()
        return self.finish(last_sum)

    def finish(self, last_sum):
        self.pause_load()
        self.stop_load()
        ok, el, why = self.converge(self.a.qtimeout)
        self.ev('final convergence: %s in %.1f s: %s' % (ok, el, why))
        if not ok:
            raise Fail('final convergence failed: %s' % why)
        idc = idle_drain(self.idle_sample, time.sleep, self.a.idle, IDLE_RETRIES, self.ev)
        ok2, el2, why2 = self.converge(60)
        if not ok2:
            raise Fail('convergence after the idle window failed: %s' % why2)
        sl = self.slopes()
        gc = growth_check(self.history, self.t_start, self.a.warmup, self.a.max_growth_pct_h, list(self.nodes),
                          self.a.growth_t)
        mem_flags = gc['flags']
        idle_flags = idc['flags']
        ld = self.load_stats(0)
        res = self.summary(ld)
        res.update({'final': why, 'final_after_idle': why2, 'slopes': sl, 'growth_check': gc,
                    'growth_flags': mem_flags, 'idle_check': {k: v for k, v in idc.items() if k != 'sample'},
                    'idle_flags': idle_flags, 'idle_sample': idle_fields(idc['sample'])})
        bad = mem_flags or idle_flags or ld['errors'] or ld['conn_errors']
        res['verdict'] = 'CHECK' if bad else 'PASS'
        self.write(res)
        line = self.summary_line(last_sum)
        progress(line)
        progress('%s soak END %s: %d s, %.1fM ops, %d quiesce checks ok, %d link kills with a partial resync, '
                 'final digests %s, growth flags %s, idle residue %s, load errors %d, warnings %d, '
                 'max latency event %s ms' % (
                     self.topo, res['verdict'], res['duration_s'], ld['ops'] / 1e6, len(self.quiesce),
                     len(self.link_kills), why2[:120], mem_flags or 'none', idle_flags or 'none',
                     sum(ld['errors'].values()),
                     len(self.warnings), max(self.lat_max.values() or [0])))
        self.ev('END %s' % res['verdict'])
        return res

    def idle_sample(self):
        """One sample without load after an idle window. Return the rows of the nodes."""
        self.tick += 1
        return self.sample(False)['nodes']

    def summary(self, ld):
        dur = round(time.time() - self.t_start) if self.t_start else 0
        return {'mode': 'soak', 'topology': self.topo, 'run': self.run, 'start': self.t_start,
                'config': {k: v for k, v in vars(self.a).items() if k != 'func'}, 'duration_s': dur,
                'ops': ld['ops'], 'load_errors': ld['errors'], 'conn_errors': ld['conn_errors'],
                'batch_p99_max_ms': ld['batch_p99'], 'probe_p99_max_ms': ld['probe_p99'],
                'client_max_ms': max(ld['batch_max'], ld['probe_max']), 'quiesce': self.quiesce,
                'link_kills': self.link_kills, 'latency_max_ms': self.lat_max, 'warnings': self.warnings}

    def write(self, res):
        results.write_summary(self.run, res, report_text(res))


def loaded_after_warmup(history, t_start, warmup):
    """The samples under load from t_start + warmup on."""
    return [r for r in history if r['loaded'] and r['t'] >= t_start + warmup]


def slopes(history, t_start, warmup, window, nodes):
    """The linear fit of each SLOPE_FIELDS counter of each node over the last window seconds after the warmup."""
    if not history:
        return {}
    t_lo = max(t_start + warmup, history[-1]['t'] - window)
    h = [r for r in history if r['t'] >= t_lo and r['loaded']]
    out = {}
    if len(h) < 10:
        return out
    xs = [(r['t'] - t_lo) / 3600.0 for r in h]
    mx = sum(xs) / len(xs)
    sxx = sum((x - mx) ** 2 for x in xs)
    for n in nodes:
        out[n] = {}
        for f in SLOPE_FIELDS:
            ys = [num(r['nodes'][n].get(f)) for r in h]
            my = sum(ys) / len(ys)
            sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
            sl = sxy / sxx if sxx else 0
            out[n][f] = {'mean': my, 'slope_per_h': sl, 'pct_per_h': (100 * sl / my) if my else 0,
                         'first': ys[0], 'last': ys[-1], 'min': min(ys), 'max': max(ys)}
    out['_window_h'] = (h[-1]['t'] - h[0]['t']) / 3600.0
    return out


def growth_buckets(h):
    """Split the samples h into buckets: whole hours from the first sample if h spans 2 h or more, else thirds."""
    span = h[-1]['t'] - h[0]['t']
    if span >= 7200:
        b = {}
        for r in h:
            b.setdefault(int((r['t'] - h[0]['t']) // 3600), []).append(r)
        first = b[0]
        last = [r for r in h if r['t'] > h[-1]['t'] - 3600]
        return 'hour', [b[k] for k in sorted(b)], first, last
    k = len(h) // 3
    return 'third', [h[:k], h[k:len(h) - k], h[len(h) - k:]], h[:k], h[len(h) - k:]


def growth_blocks(h):
    """Split the samples h into blocks of GROWTH_BLOCK_S seconds (1/12 of the span below 2 h). The tail joins the
    last block. Return the block length in seconds and the blocks."""
    span = h[-1]['t'] - h[0]['t']
    blk = GROWTH_BLOCK_S if span >= 7200 else max(span / 12.0, 1.0)
    nb = max(1, int(span // blk))
    b = {}
    for r in h:
        b.setdefault(min(nb - 1, int((r['t'] - h[0]['t']) // blk)), []).append(r)
    return blk, [b[k] for k in sorted(b)]


def trend(xs, ys):
    """The least-squares slope of ys against xs, its standard error and t = slope / SE. With no residual, t is
    GROWTH_T_CAP with the sign of the slope."""
    n = len(xs)
    if n < 3:
        return 0.0, 0.0, 0.0
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    if not sxx:
        return 0.0, 0.0, 0.0
    sl = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
    ssr = sum((y - my - sl * (x - mx)) ** 2 for x, y in zip(xs, ys))
    se = (ssr / (n - 2) / sxx) ** 0.5
    if se <= 1e-12 * max(abs(sl), 1.0):
        return sl, se, GROWTH_T_CAP if sl > 0 else (-GROWTH_T_CAP if sl < 0 else 0.0)
    return sl, se, sl / se


def growth_check(history, t_start, warmup, max_pct_h, nodes, min_t=3.0):
    """Check the GROWTH_FIELDS counters of each node on the samples under load after the warmup. Fit a line through
    the block means against time. A counter is a flag when the slope is above max_pct_h percent per hour of the
    first window mean, t = slope / SE is at least min_t, and the last window mean is above the first window mean by
    more than max_pct_h percent for each hour between the window centers (at least GROWTH_MIN_PCT). The windows are
    the first and the last hour, or the first and the last third below 2 h."""
    h = loaded_after_warmup(history, t_start, warmup)
    res = {'basis': None, 'samples': len(h), 'counters': {}, 'flags': []}
    if len(h) < 10:
        res['note'] = 'too few samples under load after the warmup'
        return res
    basis, buckets, first, last = growth_buckets(h)
    blk, blocks = growth_blocks(h)
    gap_h = (sum(r['t'] for r in last) / len(last) - sum(r['t'] for r in first) / len(first)) / 3600.0
    limit = max(GROWTH_MIN_PCT, max_pct_h * gap_h)
    xs = [(sum(r['t'] for r in b) / len(b) - h[0]['t']) / 3600.0 for b in blocks]
    res.update({'basis': basis, 'span_h': (h[-1]['t'] - h[0]['t']) / 3600.0, 'gap_h': gap_h, 'limit_pct': limit,
                'max_growth_pct_h': max_pct_h, 'min_t': min_t, 'block_s': blk, 'blocks': len(blocks)})
    for n in nodes:
        res['counters'][n] = {}
        for f in GROWTH_FIELDS:
            def mean(rs):
                return sum(num(r['nodes'][n].get(f)) for r in rs) / len(rs)
            fm, lm = mean(first), mean(last)
            base = max(abs(fm), 1)
            rise = 100.0 * (lm - fm) / base
            sl, se, t = trend(xs, [mean(b) for b in blocks])
            spct = 100.0 * sl / base
            flag = spct > max_pct_h and t >= min_t and rise > limit
            res['counters'][n][f] = {'first_mean': fm, 'last_mean': lm, 'rise_pct': rise, 'slope_pct_h': spct,
                                     'se_pct_h': 100.0 * se / base, 't': t,
                                     'means': [mean(b) for b in buckets if b], 'flag': flag}
            if flag:
                res['flags'].append('%s %s %+.2f %%/h t %.1f, %+.2f %% in %.1f h (limit %.2f %%)' % (
                    n, f, spct, t, rise, gap_h, limit))
    return res


def idle_fields(nodes):
    """The fields of the idle sample that summary.json keeps for each node."""
    keep = ('used_memory', 'dbsize') + IDLE_ZERO_FIELDS + IDLE_DBSIZE_FIELDS
    return {n: {f: row.get(f) for f in keep} for n, row in nodes.items()}


def idle_check(nodes):
    """Check the idle sample of each node: the IDLE_ZERO_FIELDS counters must be 0 and the IDLE_DBSIZE_FIELDS counters
    must not be above dbsize. A field that a node does not have is not checked. Return the checked fields, the fields
    that no node has, the residue entries and the flag lines."""
    fields = IDLE_ZERO_FIELDS + IDLE_DBSIZE_FIELDS
    have = [f for f in fields if any(row.get(f) is not None for row in nodes.values())]
    residue = []
    for n, row in nodes.items():
        for f in have:
            v = row.get(f)
            if v is None:
                continue
            if f in IDLE_ZERO_FIELDS:
                if num(v) != 0:
                    residue.append({'node': n, 'field': f, 'value': num(v), 'limit': 0})
            elif row.get('dbsize') is not None and num(v) > num(row['dbsize']):
                residue.append({'node': n, 'field': f, 'value': num(v), 'limit': num(row['dbsize'])})
    flags = ['%s %s %d (%s)' % (r['node'], r['field'], r['value'],
                                'limit 0' if r['field'] in IDLE_ZERO_FIELDS else '> dbsize %d' % r['limit'])
             for r in residue]
    return {'fields': have, 'missing': [f for f in fields if f not in have], 'residue': residue, 'flags': flags}


def idle_drain(sample, sleep, idle, retries=IDLE_RETRIES, log=None):
    """Wait idle seconds, take a sample with sample() (rows of the nodes) and check it with idle_check(). While a
    residue stays, do this again up to retries more times, because the GC can need a full pass. Return the last check,
    with the number of samples, the residue count of each sample and the last sample."""
    counts = []
    for i in range(1 + retries):
        if log:
            log('idle %d s for the GC (window %d of at most %d)' % (idle, i + 1, 1 + retries))
        sleep(idle)
        nodes = sample()
        chk = idle_check(nodes)
        counts.append(len(chk['residue']))
        if log:
            log('idle drain window %d: residue %s' % (i + 1, chk['flags'] or 'none'))
        if not chk['residue']:
            break
    chk.update({'samples': len(counts), 'residue_counts': counts, 'idle_s': idle, 'sample': nodes})
    return chk


def idle_text(s):
    """The lines of the idle drain check of the summary s for summary.txt."""
    c = s.get('idle_check')
    if not c:
        if s.get('idle_sample'):
            return ['idle drain check: old format without the check ("mmtorture.py tool soakcheck RUN" computes it)']
        return ['idle drain check: no idle sample'] if s.get('verdict') in ('PASS', 'CHECK') else []
    head = 'idle drain check (%s%s): %s' % (
        'after %d idle windows, ' % c['samples'] if c.get('samples') else '', ', '.join(c['fields']) or 'no field',
        'residue' if c['flags'] else 'no residue')
    L = [head]
    if c.get('missing'):
        L.append('  not in the idle sample: %s' % ', '.join(c['missing']))
    L.extend('  %s  IDLE RESIDUE' % x for x in c['flags'])
    return L


def growth_text(g):
    """The lines of the growth check for summary.txt."""
    if not g:
        return []
    if not g.get('basis'):
        return ['growth check: %s (%d)' % (g.get('note'), g.get('samples') or 0)]
    if 'min_t' not in g:
        L = ['growth check (%d samples, %.1f h, old format without the trend test; "mmtorture.py tool soakcheck RUN" '
             'computes it again):' % (g['samples'], g['span_h'])]
    else:
        L = ['growth check (%d samples under load after the warmup, %.1f h, %d blocks of %.0f s): flag if the slope '
             'of the block means is above %.2f %%/h, t >= %.1f, and the last %s mean is above the first %s mean by '
             'more than %.2f %% (%.1f h apart, at least %.0f %%); %s means:' % (
                 g['samples'], g['span_h'], g['blocks'], g['block_s'], g['max_growth_pct_h'], g['min_t'],
                 g['basis'], g['basis'], g['limit_pct'], g['gap_h'], GROWTH_MIN_PCT,
                 'hourly' if g['basis'] == 'hour' else 'third')]
    for n, fs in g['counters'].items():
        for f, c in fs.items():
            tr = ('slope %+6.2f %%/h t %+6.1f' % (c['slope_pct_h'], c['t'])) if 't' in c else 'slope - t -'
            L.append('  %-4s %-24s first %.0f last %.0f %+7.2f %%  %s  %s%s' % (
                n, f, c['first_mean'], c['last_mean'], c['rise_pct'], tr, ' '.join('%.0f' % m for m in c['means']),
                '  FLAG' if c['flag'] else ''))
    return L


def report_text(s):
    """The text summary of a soak run (summary.txt and 'mmtorture.py report')."""
    q = s.get('quiesce') or []
    L = ['mmtorture soak %s  %s' % (s.get('topology'), s.get('run')), 'RESULT: %s' % s.get('verdict')]
    if s.get('fail'):
        L.append('fail: %s' % s['fail'])
    dur = max(1, s.get('duration_s') or 0)
    L.append('duration %.1f h, ops %.1fM (%.0f/s)' % (dur / 3600.0, (s.get('ops') or 0) / 1e6, (s.get('ops') or 0) / dur))
    L.append('quiesce %d/%d ok, max %.1f s; final %s' % (sum(x['ok'] for x in q), len(q),
                                                       max([x['secs'] for x in q] or [0]), s.get('final_after_idle')))
    lk = s.get('link_kills') or []
    L.append('link kills %d, back with a partial resync %d, max %.2f s: %s' % (
        len(lk), sum(1 for x in lk if x.get('back_s') is not None), max([x.get('back_s') or 0 for x in lk] or [0]),
        ', '.join('%s %s' % (x['node'], x['kind']) for x in lk) or '-'))
    L.append('load errors %s, conn errors %s, batch p99 max %.1f ms, probe p99 max %.1f ms, client max %.0f ms' % (
        s.get('load_errors'), s.get('conn_errors'), s.get('batch_p99_max_ms') or 0, s.get('probe_p99_max_ms') or 0,
        s.get('client_max_ms') or 0))
    L.append('latency max %s' % s.get('latency_max_ms'))
    L.append('warnings %d, growth flags %s, idle residue %s' % (len(s.get('warnings') or []), s.get('growth_flags'),
                                                               s.get('idle_flags')))
    kinds = {}
    for w in s.get('warnings') or []:
        k = re.sub(r'[0-9.]+', '#', w.split('#', 1)[-1])[:70]
        kinds[k] = kinds.get(k, 0) + 1
    for k, n in sorted(kinds.items(), key=lambda x: -x[1])[:5]:
        L.append('  %4d %s' % (n, k))
    L.extend(idle_text(s))
    L.extend(growth_text(s.get('growth_check')))
    agg = {}
    for node, m in (s.get('slopes') or {}).items():
        if not isinstance(m, dict):
            continue
        for k, v in m.items():
            a = agg.setdefault(k, [None, None, 0, 0])
            p = v['pct_per_h']
            a[0] = p if a[0] is None else min(a[0], p)
            a[1] = p if a[1] is None else max(a[1], p)
            a[2] = v['min'] if not a[2] else min(a[2], v['min'])
            a[3] = max(a[3], v['max'])
    if agg:
        L.append('slopes after warmup, information only (% per h, min..max over nodes; value min..max):')
        for k, (lo, hi, vmin, vmax) in agg.items():
            L.append('  %-28s %+7.2f .. %+7.2f   %s .. %s' % (k, lo, hi, vmin, vmax))
    return '\n'.join(L)


def add_args(p):
    which = __import__('shutil').which('valkey-server')
    p.add_argument('--topology', '--mode', dest='topology', choices=('mesh', 'cluster'), required=True)
    p.add_argument('--src', default=os.environ.get('VALKEY_SRC') or (os.path.dirname(which) if which else None),
                   help='directory with valkey-server and valkey-cli (default: VALKEY_SRC, else the PATH)')
    p.add_argument('--base-port', type=int, required=True)
    p.add_argument('--duration', type=int, default=900)
    p.add_argument('--rate', type=int, default=3000, help='ops/s for each primary')
    p.add_argument('--loaders', type=int, default=1, help='load processes for each primary, they share RATE')
    p.add_argument('--depth', type=int, default=10)
    p.add_argument('--quiesce', type=int, default=5, help='ticks of 60 s between two convergence checks')
    p.add_argument('--qtimeout', type=int, default=120)
    p.add_argument('--idle', type=int, default=60,
                   help='seconds without load at the end before the idle drain check (up to %d more windows while a '
                        'GC counter has a residue)' % IDLE_RETRIES)
    p.add_argument('--warmup', type=int, default=1800)
    p.add_argument('--slope-window', type=int, default=3 * 3600)
    p.add_argument('--max-growth-pct-h', type=float, default=0.5,
                   help='growth check: limit of the slope of the block means in percent per hour, and of the rise '
                        'between the first and the last window for each hour between them (min 2 %%)')
    p.add_argument('--growth-t', type=float, default=3.0,
                   help='growth check: minimum t (slope / standard error) of the block means for a flag')
    p.add_argument('--summary-every', type=int, default=1800)
    p.add_argument('--seed', type=int, default=122)
    p.add_argument('--out', default=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'runs'))
    p.add_argument('--keep-on-fail', action='store_true')
    p.add_argument('--no-aof', action='store_true', help='no node with appendonly yes')
    p.add_argument('--events', default='bgsave,bgrewriteaof,clientkill', help='event kinds, comma list, or none')
    p.add_argument('--event-every', type=int, default=5, help='ticks between two events')
    p.add_argument('--link-timeout', type=int, default=30,
                   help='seconds for a killed MM link to come back with a partial resync')
    p.add_argument('--node-wait', type=int, default=300, help='seconds for a node to answer PONG after its start')
    p.add_argument('--server-args', default='', help='extra valkey-server arguments of all nodes')
    p.add_argument('--tag', default='', help='suffix of the run directory')
    p.add_argument('--monitor', default='', help='record the MONITOR lines of each node that contain this text')


def run(a, port_min, port_max):
    """Run a soak. Return the exit code: 0 PASS or CHECK, 1 FAIL, 2 setup error, 130 interrupted."""
    a.out = os.path.abspath(a.out)
    if not a.src or not os.access(os.path.join(a.src, 'valkey-server'), os.X_OK):
        print('SETUP ERROR: no valkey-server in --src %s' % a.src, file=sys.stderr)
        return 2
    a.src = os.path.abspath(a.src)
    last = a.base_port + (3 if a.topology == 'mesh' else 15)
    if a.base_port < port_min or last > port_max:
        print('SETUP ERROR: ports %d-%d are not in %d-%d' % (a.base_port, last, port_min, port_max), file=sys.stderr)
        return 2
    s = Soak(a)
    t0 = time.time()
    code = 0
    res = None
    try:
        res = s.run_soak()
    except Fail as e:
        code = 1
        s.fail = str(e)
        s.ev('FAIL: %s' % e)
        progress('%s soak FAIL after %d min: %s (run %s)' % (a.topology, (time.time() - (s.t_start or time.time()))
                                                             / 60, e, s.run))
        try:
            with open(os.path.join(s.run, 'fail.txt'), 'w') as f:
                f.write(str(e) + '\n')
                for n in s.nodes.values():
                    try:
                        f.write('--- %s\n%s\n' % (n.name, n.cmd('INFO', 'everything')))
                    except (OSError, ConnectionError) as e2:
                        f.write('--- %s: %s\n' % (n.name, e2))
        except OSError:
            pass
        after = None
        if s.procs:
            try:
                s.pause_load()
                s.stop_load()
                ok, el, why = s.converge(a.qtimeout)
                after = '%s in %.1f s: %s' % ('converged' if ok else 'NOT converged', el, why)
                s.ev('after the FAIL, load stopped: data %s' % after)
                progress('%s after the FAIL, load stopped: data %s in %.1f s' % (
                    a.topology, 'converged' if ok else 'NOT converged', el))
            except (Fail, OSError, ConnectionError) as e3:
                s.ev('after the FAIL: convergence check error %s' % e3)
        res = s.summary(s.load_stats(0)) if s.t_start else {'mode': 'soak', 'topology': a.topology, 'run': s.run}
        res.update({'verdict': 'FAIL', 'fail': str(e), 'after_fail': after})
        s.write(res)
    except KeyboardInterrupt:
        code = 130
        s.ev('interrupted')
    except Exception as e:
        code = 3
        s.ev('HARNESS ERROR %s: %s' % (type(e).__name__, e))
        res = {'mode': 'soak', 'topology': a.topology, 'run': s.run, 'verdict': 'ERROR', 'fail': repr(e)}
        s.write(res)
    finally:
        if s.procs:
            s.stop_load()
        if code == 0 or not a.keep_on_fail:
            stop_nodes(list(s.nodes.values()), 5, s.ev)
            s.ev('nodes stopped')
        else:
            s.ev('nodes kept up for a look (keep-on-fail)')
        for m in s.mons:
            try:
                os.killpg(m.pid, signal.SIGTERM)
            except OSError:
                pass
    if res:
        results.record(a.out, 'soak', s.run, res.get('verdict'), t0, {
            'topology': a.topology, 'tag': a.tag, 'ops': res.get('ops'), 'fail': res.get('fail'),
            'quiesce_ok': sum(1 for x in res.get('quiesce') or [] if x['ok']), 'quiesce': len(res.get('quiesce') or []),
            'link_kills': len(res.get('link_kills') or []), 'growth_flags': res.get('growth_flags'),
            'idle_flags': res.get('idle_flags'),
            'load_errors': sum((res.get('load_errors') or {}).values()), 'warnings': len(res.get('warnings') or [])})
        print(report_text(res))
    return code
