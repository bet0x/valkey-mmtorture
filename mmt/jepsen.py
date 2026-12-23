# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Jepsen mode: partition test of Valkey multi-master in Docker containers.

The nodes run in containers of the lab image (mmtorture.py image) on an own bridge network; the host connects to the
container IPs, so no host port is used. A nemesis cuts links with iptables inside the containers (both ways, one way,
majority/minority, one pair, a bridge, cluster sides; DROP or REJECT), delays links with tc netem, sets the wall clock
skew of nodes (the clock skew shim of the test suite, one file for each node), kills nodes with SIGKILL and starts them
again (with or without AOF), restarts nodes with SIGTERM and stops them with SIGSTOP. Workers write on all nodes during
the faults and record each operation with its invoke and complete time and its result (ok, fail, unknown). At the end
the harness heals all faults, waits for convergence, dumps all keys of each node and checks the history with the one
checker (check.check_history): registers, counters, lists, dumps and digests, node logs.
"""
import json
import os
import random
import shutil
import threading
import time
import traceback

from . import check, containers, results
from .common import Conn, RErr, key_slot, parse_info, progress, sh, slot_ranges


def plog(run, msg):
    line = '%s %s' % (time.strftime('%F %T'), msg)
    print(line, flush=True)
    if run:
        with open(os.path.join(run, 'run.log'), 'a') as f:
            f.write(line + '\n')


class Lab:
    """The containers, the network and the current faults of a run."""

    def __init__(self, a, run):
        self.a = a
        self.run = run
        self.nc = a.clusters
        if self.nc:
            self.size = a.cluster_size
            self.n = self.nc * self.size
            self.sides = [chr(ord('A') + c) for c in range(self.nc)]
            self.names = ['%s%d' % (sd.lower(), j + 1) for sd in self.sides for j in range(self.size)]
            self.ips = ['%s.%d' % (a.subnet, 11 + 10 * c + j) for c in range(self.nc) for j in range(self.size)]
            self.side_of = [i // self.size for i in range(self.n)]
            self.ends = [e for _, e in slot_ranges(self.size)]
        else:
            self.n = a.nodes
            self.names = ['n%d' % (i + 1) for i in range(self.n)]
            self.ips = ['%s.%d' % (a.subnet, 11 + i) for i in range(self.n)]
            self.sides = list(self.names)
            self.side_of = list(range(self.n))
        self.prefix = a.prefix
        self.net = '%s-net' % self.prefix
        self.cont = ['%s-%s' % (self.prefix, nm) for nm in self.names]
        self.aof = [self.aof_of(i) for i in range(self.n)]
        self.lock = threading.RLock()
        self.epoch = [0] * self.n
        self.down = [False] * self.n
        self.paused = [False] * self.n
        self.drops = set()
        self.reject = False
        self.delay = {}
        self.skew = [0] * self.n
        self.events = []
        self.skew_log = [[(0.0, 0)] for _ in range(self.n)]

    def aof_of(self, i):
        if self.a.aof == 'mixed':
            return 'yes' if i % 2 == 0 else 'no'
        return self.a.aof

    def owner(self, side, key):
        """The node of a side that serves the key: the node itself in a mesh, the owner of the slot in a cluster
        (all clusters have the same slot ranges)."""
        if not self.nc:
            return side
        slot = key_slot(key)
        j = 0
        while slot > self.ends[j]:
            j += 1
        return side * self.size + j

    def peers(self, i):
        return [j for j in range(self.n) if j != i]

    def partners(self, i):
        """The nodes that get the writes of node i: the peers in a mesh, the owners of the same slots in the other
        clusters."""
        if not self.nc:
            return self.peers(i)
        j = i % self.size
        return [c * self.size + j for c in range(self.nc) if c != self.side_of[i]]

    def sentinel_key(self, i):
        if not self.nc:
            return 'ck:%s' % self.names[i]
        j = i % self.size
        t = 0
        while True:
            k = 'ck:%s:{t%d}' % (self.names[i], t)
            if self.owner(0, k) == j:
                return k
            t += 1

    def event(self, kind, **kw):
        e = dict(t=time.time(), kind=kind, **kw)
        with self.lock:
            self.events.append(e)
        return e

    def node_dir(self, i):
        return os.path.join(self.run, 'nodes', self.names[i])

    def skew_path(self, i):
        return os.path.join(self.run, 'skew', self.names[i])

    def server_args(self, i):
        args = ['valkey-server', '--bind', '0.0.0.0', '--port', '6379', '--protected-mode', 'no', '--dir', '/data',
                '--save', '', '--appendonly', self.aof[i], '--appendfsync', 'everysec', '--logfile', '/data/valkey.log',
                '--active-replica', 'yes', '--multi-master', 'yes', '--replica-read-only', 'no',
                '--repl-diskless-sync-delay', '0', '--repl-timeout', '10', '--enable-debug-command', 'yes']
        if self.nc:
            peers = ' '.join('%s:6379' % self.ips[c * self.size] for c in range(self.nc) if c != self.side_of[i])
            args += ['--cluster-enabled', 'yes', '--cluster-config-file', 'nodes.conf', '--cluster-node-timeout', '3000',
                     '--cluster-require-full-coverage', 'no', '--multi-master-peers', peers]
        if self.a.server_args:
            args += self.a.server_args.split()
        return args

    def run_cmd(self, i):
        """The docker run command of node i."""
        uid = '%d:%d' % (os.getuid(), os.getgid())
        return ['docker', 'run', '-d', '--name', self.cont[i], '--hostname', self.names[i], '--network', self.net,
                '--ip', self.ips[i], '--cap-add', 'NET_ADMIN', '--user', uid, '--cpus', '2',
                '-v', '%s:/data' % self.node_dir(i), '-v', '%s:/skew' % os.path.join(self.run, 'skew'),
                '-e', 'SKEW_FILE=/skew/%s' % self.names[i], '-e', 'LD_PRELOAD=/usr/local/lib/clock_skew.so',
                self.a.image] + self.server_args(i)

    def form_clusters(self):
        """Make each cluster: config epochs, MEET, the same slot ranges in each cluster, wait for cluster_state ok."""
        for c in range(self.nc):
            nodes = [c * self.size + j for j in range(self.size)]
            for e, i in enumerate(nodes):
                cc = self.conn(i)
                cc.cmd('CLUSTER', 'SET-CONFIG-EPOCH', e + 1)
                cc.close()
            cc = self.conn(nodes[0])
            for i in nodes[1:]:
                cc.cmd('CLUSTER', 'MEET', self.ips[i], 6379)
            cc.close()
            start = 0
            for j, i in enumerate(nodes):
                cc = self.conn(i)
                r = cc.cmd('CLUSTER', 'ADDSLOTSRANGE', start, self.ends[j])
                cc.close()
                if r != 'OK':
                    raise RuntimeError('ADDSLOTSRANGE on %s: %s' % (self.names[i], r))
                start = self.ends[j] + 1
        t = time.time()
        while time.time() - t < 90:
            ok = True
            for i in range(self.n):
                cc = self.conn(i)
                inf = parse_info(cc.cmd('CLUSTER', 'INFO'))
                cc.close()
                if inf.get('cluster_state') != 'ok' or inf.get('cluster_known_nodes') != str(self.size):
                    ok = False
            if ok:
                return
            time.sleep(0.5)
        raise RuntimeError('the clusters did not get cluster_state ok in 90 s')

    def create(self):
        self.destroy()
        containers.ensure_network(self.net, self.a.subnet + '.0/24')
        os.makedirs(os.path.join(self.run, 'skew'), exist_ok=True)
        for i in range(self.n):
            os.makedirs(self.node_dir(i), exist_ok=True)
            with open(self.skew_path(i), 'w') as f:
                f.write('0\n')
            sh(self.run_cmd(i), check=True)
        for i in range(self.n):
            self.wait_up(i, 30)
        if self.nc:
            self.form_clusters()
        else:
            self.link_all()

    def destroy(self):
        containers.remove_containers(containers.containers_with_prefix(self.prefix))
        containers.remove_network(self.net)

    def conn(self, i, timeout=5.0):
        return Conn(self.ips[i], 6379, timeout, connect_timeout=timeout)

    def ping(self, i, timeout=2.0):
        try:
            c = self.conn(i, timeout)
            r = c.cmd('PING')
            c.close()
            return r
        except (OSError, ConnectionError) as e:
            return RErr('net %s' % e)

    def wait_up(self, i, limit):
        t = time.time()
        while time.time() - t < limit:
            if self.ping(i) == 'PONG':
                return True
            time.sleep(0.1)
        return False

    def link(self, i):
        if self.nc:
            return
        c = self.conn(i, 10)
        for j in self.peers(i):
            r = c.cmd('REPLICAOF', 'ADD', self.ips[j], 6379)
            if isinstance(r, RErr):
                plog(self.run, 'REPLICAOF ADD %s on %s: %s' % (self.names[j], self.names[i], r))
        c.close()

    def link_all(self):
        for i in range(self.n):
            self.link(i)

    def info(self, i, section='multimaster', timeout=2.0):
        try:
            c = self.conn(i, timeout)
            r = c.cmd('INFO', section)
            c.close()
            return parse_info(r) if isinstance(r, str) else {}
        except (OSError, ConnectionError):
            return {}

    def apply_net(self, i):
        """Write the iptables rules and the netem delay of node i from the current fault state."""
        with self.lock:
            srcs = sorted(src for (dst, src) in self.drops if dst == i)
            reject = self.reject
            d = self.delay.get(i)
        lines = ['iptables -F INPUT']
        for s in srcs:
            if reject:
                lines.append('iptables -A INPUT -s %s -p tcp -j REJECT --reject-with tcp-reset' % self.ips[s])
            lines.append('iptables -A INPUT -s %s -j DROP' % self.ips[s])
        lines.append('tc qdisc del dev eth0 root 2>/dev/null; true')
        if d:
            lines.append('tc qdisc add dev eth0 root netem %s' % ' '.join(containers.netem_args(d[0], d[1])))
        p = containers.dexec(self.cont[i], '; '.join(lines))
        if p.returncode != 0 and not self.down[i]:
            plog(self.run, 'net rules of %s: rc %d %s' % (self.names[i], p.returncode, p.stderr.strip()[:200]))

    def apply_net_all(self, nodes=None):
        ths = [threading.Thread(target=self.apply_net, args=(i,)) for i in (nodes if nodes is not None else range(self.n))
               if not self.down[i]]
        for t in ths:
            t.start()
        for t in ths:
            t.join()

    def set_skew(self, i, usec):
        with open(self.skew_path(i) + '.tmp', 'w') as f:
            f.write('%d\n' % usec)
        os.replace(self.skew_path(i) + '.tmp', self.skew_path(i))
        with self.lock:
            self.skew[i] = usec
            self.skew_log[i].append((time.time(), usec))

    def kill(self, i, sig='KILL'):
        e = self.event('kill' if sig == 'KILL' else 'term', node=i, epoch=self.epoch[i])
        with self.lock:
            self.down[i] = True
        if sig == 'KILL':
            sh(['docker', 'kill', '-s', 'KILL', self.cont[i]])
        else:
            sh(['docker', 'stop', '-t', '30', self.cont[i]], timeout=60)
        t = time.time()
        while time.time() - t < 30:
            if not containers.container_running(self.cont[i]):
                break
            time.sleep(0.1)
        with self.lock:
            self.paused[i] = False
        e['end'] = time.time()
        return e

    def start(self, i):
        with self.lock:
            self.epoch[i] += 1
        e = self.event('start', node=i, epoch=self.epoch[i])
        sh(['docker', 'start', self.cont[i]], check=True)
        ok = self.wait_up(i, 120)
        with self.lock:
            self.down[i] = False
        self.apply_net(i)
        try:
            self.link(i)
        except (OSError, ConnectionError) as ex:
            plog(self.run, 'link of %s after start: %s' % (self.names[i], ex))
        e['end'] = time.time()
        e['up'] = ok
        return ok

    def pause(self, i, on):
        sh(['docker', 'kill', '-s', 'STOP' if on else 'CONT', self.cont[i]])
        with self.lock:
            self.paused[i] = on
        self.event('pause' if on else 'resume', node=i)

    def alive(self, i):
        return not self.down[i] and not self.paused[i]


class Worker(threading.Thread):
    """One client. A local worker writes only on its node; a roaming worker picks a node for each operation."""

    def __init__(self, h, node, wid, roam, seed):
        super().__init__(daemon=True)
        self.h = h
        self.lab = h.lab
        self.node = node
        self.wid = wid
        self.roam = roam
        self.r = random.Random(seed)
        self.name_ = '%s%s%d' % (self.lab.sides[node], 'r' if roam else 'w', wid)
        self.seq = 0
        self.ops = []
        self.conns = {}
        self.my_set_toks = []
        a = h.a
        self.sw_keys = ['w:%s:%d' % (self.name_, k) for k in range(a.sw_keys)]
        self.mix = [('set', 20), ('setpx', 3), ('del', 3), ('swset', 10), ('incr', 12), ('sadd', 10), ('srem', 4),
                    ('sdel', 0.15), ('hset', 10), ('hdel', 3), ('hkdel', 0.3), ('rpush', 10), ('ldel', 0.1),
                    ('get', 4)]
        self.tot = sum(w for _, w in self.mix)

    def tok(self):
        self.seq += 1
        return '%s.%d' % (self.name_, self.seq)

    def pick(self):
        x = self.r.random() * self.tot
        for k, w in self.mix:
            x -= w
            if x < 0:
                return k
        return self.mix[-1][0]

    def make(self):
        a = self.h.a
        r = self.r
        kind = self.pick()
        if kind == 'set':
            k = 'r:%d' % r.randrange(a.reg_keys)
            v = self.tok()
            return kind, k, v, ['SET', k, v]
        if kind == 'setpx':
            k = 'r:%d' % r.randrange(a.reg_keys)
            v = self.tok()
            ms = r.randint(300, 3000)
            return kind, k, v, ['SET', k, v, 'PX', ms]
        if kind == 'del':
            k = 'r:%d' % r.randrange(a.reg_keys)
            return kind, k, None, ['DEL', k]
        if kind == 'swset':
            k = r.choice(self.sw_keys)
            v = self.tok()
            return kind, k, v, ['SET', k, v]
        if kind == 'incr':
            k = 'c:%d' % r.randrange(a.ctr_keys)
            d = r.randint(1, 9)
            return kind, k, d, ['INCRBY', k, d]
        if kind == 'sadd':
            k = 's:%d' % r.randrange(a.coll_keys)
            v = self.tok()
            return kind, k, v, ['SADD', k, v]
        if kind == 'srem':
            if not self.my_set_toks:
                return self.make()
            k, v = self.my_set_toks.pop(r.randrange(len(self.my_set_toks)))
            return kind, k, v, ['SREM', k, v]
        if kind == 'sdel':
            k = 's:%d' % r.randrange(a.coll_keys)
            return kind, k, None, ['DEL', k]
        if kind == 'hset':
            k = 'h:%d' % r.randrange(a.coll_keys)
            f = 'f%d' % r.randrange(a.fields)
            v = self.tok()
            return kind, k, [f, v], ['HSET', k, f, v]
        if kind == 'hdel':
            k = 'h:%d' % r.randrange(a.coll_keys)
            f = 'f%d' % r.randrange(a.fields)
            return kind, k, [f, None], ['HDEL', k, f]
        if kind == 'hkdel':
            k = 'h:%d' % r.randrange(a.coll_keys)
            return kind, k, None, ['DEL', k]
        if kind == 'rpush':
            k = 'l:%d' % r.randrange(a.coll_keys)
            v = self.tok()
            return kind, k, v, ['RPUSH', k, v]
        if kind == 'ldel':
            k = 'l:%d' % r.randrange(a.coll_keys)
            return kind, k, None, ['DEL', k]
        k = 'r:%d' % r.randrange(a.reg_keys)
        return 'get', k, None, ['GET', k]

    def get_conn(self, i):
        c = self.conns.get(i)
        if c is not None:
            return c
        if not self.lab.alive(i):
            return None
        ep = self.lab.epoch[i]
        try:
            c = self.lab.conn(i, self.h.a.op_timeout)
        except OSError:
            return None
        c.epoch = ep
        self.conns[i] = c
        return c

    def drop(self, i):
        c = self.conns.pop(i, None)
        if c is not None:
            c.close()

    def run(self):
        h = self.h
        period = 1.0 / h.a.rate
        nxt = time.time()
        while not h.stop_load.is_set():
            nxt += period
            dt = nxt - time.time()
            if dt > 0:
                time.sleep(dt)
            else:
                nxt = time.time()
            kind, key, arg, cmd = self.make()
            side = self.r.randrange(len(self.lab.sides)) if self.roam else self.node
            i = self.lab.owner(side, key)
            c = self.get_conn(i)
            if c is None:
                if kind == 'srem':
                    self.my_set_toks.append((key, arg))
                time.sleep(0.02)
                continue
            op = {'w': self.name_, 'n': i, 'e': c.epoch, 'f': kind, 'k': key, 'a': arg, 'ti': time.time()}
            if kind == 'setpx':
                op['px'] = cmd[4]
            try:
                rep = c.cmd(*cmd)
                op['tc'] = time.time()
                if isinstance(rep, RErr):
                    op['o'] = 'fail'
                    op['r'] = str(rep)[:80]
                else:
                    op['o'] = 'ok'
                    if kind in ('get', 'del', 'sdel', 'hkdel', 'ldel', 'srem', 'hdel', 'incr'):
                        op['r'] = rep
            except (OSError, ConnectionError, ValueError) as e:
                op['tc'] = time.time()
                op['o'] = 'info'
                op['r'] = '%s %s' % (type(e).__name__, str(e)[:60])
                self.drop(i)
            if kind == 'sadd' and op['o'] != 'fail':
                self.my_set_toks.append((key, arg))
            self.ops.append(op)
        for i in list(self.conns):
            self.drop(i)


class Checkpointer(threading.Thread):
    """Sentinel writes: SET ck:<node> <seq> on the node, then GET of it on the peers. A peer that has seq s applied
    all writes that the node acknowledged before the SET of s (the frames of one origin apply in order)."""

    def __init__(self, h, i):
        super().__init__(daemon=True)
        self.h = h
        self.lab = h.lab
        self.i = i
        self.sent = []
        self.conf = {}

    def run(self):
        lab = self.lab
        i = self.i
        key = lab.sentinel_key(i)
        while not self.h.stop_load.is_set():
            time.sleep(0.5)
            if not lab.alive(i):
                continue
            t0 = time.time()
            try:
                c = lab.conn(i, 2)
                r = c.cmd('SET', key, '%d' % (int(t0 * 1e6)))
                c.close()
                if r != 'OK':
                    continue
            except (OSError, ConnectionError):
                continue
            self.sent.append((int(t0 * 1e6), t0, lab.epoch[i]))
            for j in lab.partners(i):
                if not lab.alive(j):
                    continue
                try:
                    c = lab.conn(j, 1)
                    v = c.cmd('GET', key)
                    c.close()
                except (OSError, ConnectionError):
                    continue
                if isinstance(v, str) and not isinstance(v, RErr) and v.isdigit():
                    tconf = time.time()
                    v = int(v)
                    for (s, ts, ep) in reversed(self.sent):
                        if s > v:
                            continue
                        if s in self.conf:
                            break
                        self.conf[s] = tconf


class Monitor(threading.Thread):
    """Poll INFO multimaster of all nodes each second: the time of the last stable point (all nodes mm_status ok), the
    statuses and the samples."""

    def __init__(self, h):
        super().__init__(daemon=True)
        self.h = h
        self.lab = h.lab
        self.last_stable = 0.0
        self.statuses = {}
        self.f = open(os.path.join(h.run, 'samples.jsonl'), 'a')
        self.last_snap = 0.0

    def snap(self, t):
        """Append INFO multimaster and replication of each node to live/<node>-info.log (--info-every)."""
        lab = self.lab
        os.makedirs(os.path.join(self.h.run, 'live'), exist_ok=True)
        for i in range(lab.n):
            if not lab.alive(i):
                continue
            try:
                c = lab.conn(i, 1.0)
                text = c.cmd('INFO', 'multimaster') + c.cmd('INFO', 'replication')
                c.close()
            except (OSError, ConnectionError, TypeError):
                continue
            with open(os.path.join(self.h.run, 'live', '%s-info.log' % lab.names[i]), 'a') as f:
                f.write('### %s %.3f\n%s\n' % (time.strftime('%H:%M:%S', time.gmtime(t)), t, text))

    def run(self):
        lab = self.lab
        while not self.h.stop_mon.is_set():
            t = time.time()
            row = {'t': t}
            stable = True
            for i in range(lab.n):
                if not lab.alive(i):
                    stable = False
                    row[lab.names[i]] = 'down' if lab.down[i] else 'paused'
                    continue
                inf = lab.info(i, 'multimaster', 1.0)
                st = inf.get('mm_status', 'noreply')
                row[lab.names[i]] = st
                self.statuses[st] = self.statuses.get(st, 0) + 1
                if st != 'ok':
                    stable = False
                if st == 'diverged':
                    plog(self.h.run, 'node %s mm_status diverged' % lab.names[i])
            row['stable'] = stable
            if self.h.a.info_every and t - self.last_snap >= self.h.a.info_every:
                self.last_snap = t
                self.snap(t)
            if stable:
                self.last_stable = t
            self.f.write(json.dumps(row) + '\n')
            self.f.flush()
            time.sleep(max(0.0, 1.0 - (time.time() - t)))


class Nemesis(threading.Thread):
    """Network and process faults, one after the other, with a random hold time."""

    def __init__(self, h, seed):
        super().__init__(daemon=True)
        self.h = h
        self.lab = h.lab
        self.r = random.Random(seed)
        self.last_restart = 0.0

    def wait(self, s):
        return self.h.stop_nem.wait(s)

    def can_kill(self):
        return self.h.mon.last_stable > self.last_restart + 0.5 and not any(self.lab.down)

    def run(self):
        kinds = [('halves', 4), ('isolate', 3), ('pair', 2), ('oneway', 3), ('bridge', 2 if self.lab.n >= 5 else 0),
                 ('sides', 3 if self.lab.nc else 0),
                 ('delay', 1.5), ('kill', 3), ('term', 1), ('pause', 2.5), ('combo', 2)]
        kinds = [(k, w) for k, w in kinds if w > 0 and (not self.h.a.fault_kinds or k in self.h.a.fault_kinds)]
        tot = sum(w for _, w in kinds)
        while not self.wait(self.r.uniform(2, 8)):
            x = self.r.random() * tot
            kind = kinds[-1][0]
            for k, w in kinds:
                x -= w
                if x < 0:
                    kind = k
                    break
            if kind in ('kill', 'term') and not self.can_kill():
                kind = 'pause'
            try:
                self.do(kind)
            except Exception as e:
                plog(self.h.run, 'nemesis %s error: %s\n%s' % (kind, e, traceback.format_exc()))
                self.heal_net()

    def heal_net(self):
        lab = self.lab
        with lab.lock:
            lab.drops = set()
            lab.delay = {}
        lab.apply_net_all()
        lab.event('heal')

    def cut(self, pairs, oneway=False, reject=False):
        lab = self.lab
        with lab.lock:
            lab.reject = reject
            for a_, b_ in pairs:
                lab.drops.add((b_, a_))
                if not oneway:
                    lab.drops.add((a_, b_))
        lab.apply_net_all()

    def partition(self, kind):
        lab = self.lab
        r = self.r
        n = lab.n
        nodes = list(range(n))
        reject = r.random() < 0.3
        pairs = []
        oneway = False
        if kind == 'halves':
            r.shuffle(nodes)
            k = r.randint(1, (n - 1) // 2) if n > 2 else 1
            minority, majority = nodes[:k], nodes[k:]
            pairs = [(x, y) for x in minority for y in majority]
            desc = 'minority %s | majority %s' % ([lab.names[x] for x in minority], [lab.names[y] for y in majority])
        elif kind == 'isolate':
            x = r.randrange(n)
            pairs = [(x, y) for y in range(n) if y != x]
            desc = 'isolate %s' % lab.names[x]
        elif kind == 'pair':
            x, y = r.sample(nodes, 2)
            pairs = [(x, y)]
            desc = 'pair %s-%s' % (lab.names[x], lab.names[y])
        elif kind == 'sides':
            c1, c2 = r.sample(range(lab.nc), 2)
            xs = [i for i in nodes if lab.side_of[i] == c1]
            ys = [i for i in nodes if lab.side_of[i] == c2]
            pairs = [(x, y) for x in xs for y in ys]
            if r.random() < 0.3:
                oneway = True
                reject = False
            desc = 'clusters %s | %s%s' % (lab.sides[c1], lab.sides[c2], ' one way' if oneway else '')
        elif kind == 'oneway':
            m = r.randint(1, n - 1)
            for _ in range(m):
                x, y = r.sample(nodes, 2)
                pairs.append((x, y))
            oneway = True
            reject = False
            desc = 'one way (src->dst dropped) %s' % ', '.join('%s->%s' % (lab.names[x], lab.names[y]) for x, y in pairs)
        else:
            r.shuffle(nodes)
            b = nodes[0]
            rest = nodes[1:]
            h1, h2 = rest[:len(rest) // 2], rest[len(rest) // 2:]
            pairs = [(x, y) for x in h1 for y in h2]
            desc = 'bridge %s between %s and %s' % (lab.names[b], [lab.names[x] for x in h1], [lab.names[y] for y in h2])
        hold = r.uniform(3, 30)
        e = lab.event('partition', pkind=kind, desc=desc, reject=reject, oneway=oneway,
                      pairs=[[x, y] for x, y in pairs], hold=hold)
        self.cut(pairs, oneway, reject)
        plog(self.h.run, 'nemesis: %s%s for %.1f s' % (desc, ' (reject)' if reject else '', hold))
        self.wait(hold)
        self.heal_net()
        e['end'] = time.time()

    def do(self, kind):
        lab = self.lab
        r = self.r
        h = self.h
        if kind in ('halves', 'isolate', 'pair', 'oneway', 'bridge', 'sides'):
            self.partition(kind)
        elif kind == 'delay':
            nodes = r.sample(range(lab.n), r.randint(1, lab.n))
            with lab.lock:
                for x in nodes:
                    lab.delay[x] = (r.randint(20, 300), r.randint(0, 50))
            hold = r.uniform(5, 30)
            lab.event('delay', nodes=nodes, delay={str(x): lab.delay[x] for x in nodes}, hold=hold)
            lab.apply_net_all(nodes)
            plog(h.run, 'nemesis: delay %s for %.1f s' % (', '.join('%s %d+-%d ms' % (lab.names[x], lab.delay[x][0],
                                                                                    lab.delay[x][1]) for x in nodes), hold))
            self.wait(hold)
            self.heal_net()
        elif kind in ('kill', 'term'):
            x = r.randrange(lab.n)
            if lab.paused[x]:
                lab.pause(x, False)
            down = r.uniform(0.5, 6)
            plog(h.run, 'nemesis: %s %s (aof %s), down %.1f s' % ('kill -9' if kind == 'kill' else 'SIGTERM',
                                                                   lab.names[x], lab.aof[x], down))
            lab.kill(x, 'KILL' if kind == 'kill' else 'TERM')
            self.wait(down)
            ok = lab.start(x)
            self.last_restart = time.time()
            if not ok:
                plog(h.run, 'nemesis: %s did not answer PING 120 s after its start' % lab.names[x])
        elif kind == 'pause':
            x = r.randrange(lab.n)
            if lab.down[x]:
                return
            hold = r.uniform(1, 10)
            plog(h.run, 'nemesis: SIGSTOP %s for %.1f s' % (lab.names[x], hold))
            lab.pause(x, True)
            self.wait(hold)
            lab.pause(x, False)
        elif kind == 'combo':
            a, b = r.sample(['halves', 'isolate', 'oneway', 'pause', 'kill', 'delay'] + (['sides'] if lab.nc else []), 2)
            if 'kill' in (a, b) and not self.can_kill():
                a, b = [k if k != 'kill' else 'pause' for k in (a, b)]
            plog(h.run, 'nemesis: combo %s + %s' % (a, b))
            t2 = threading.Thread(target=self.do_safe, args=(b,))
            t2.start()
            self.do(a)
            t2.join()

    def do_safe(self, kind):
        try:
            self.do(kind)
        except Exception as e:
            plog(self.h.run, 'nemesis %s error: %s' % (kind, e))


class ClockNemesis(threading.Thread):
    """Wall clock skew of random nodes, by the clock skew shim (one skew file for each node)."""

    def __init__(self, h, seed):
        super().__init__(daemon=True)
        self.h = h
        self.lab = h.lab
        self.r = random.Random(seed)

    def run(self):
        lab = self.lab
        r = self.r
        while not self.h.stop_nem.wait(r.uniform(5, 25)):
            if r.random() < 0.4:
                for i in range(lab.n):
                    if lab.skew[i]:
                        lab.set_skew(i, 0)
                lab.event('skew', skews=list(lab.skew))
                plog(self.h.run, 'nemesis: clocks back to 0')
                continue
            i = r.randrange(lab.n)
            mx = self.h.a.max_skew_ms
            ms = r.choice([r.randint(-mx, mx), r.randint(-200, 200)])
            lab.set_skew(i, ms * 1000)
            lab.event('skew', skews=list(lab.skew))
            plog(self.h.run, 'nemesis: clock of %s %+d ms' % (lab.names[i], ms))


class Harness:
    def __init__(self, a, run):
        self.a = a
        self.run = run
        self.lab = Lab(a, run)
        self.stop_load = threading.Event()
        self.stop_nem = threading.Event()
        self.stop_mon = threading.Event()
        self.mon = None

    def go(self):
        a = self.a
        lab = self.lab
        plog(self.run, 'run %s: %d nodes, %d s, seed %d, aof %s, image %s' % (self.run, lab.n, a.duration, a.seed,
                                                                           a.aof, a.image))
        lab.create()
        t = time.time()
        while time.time() - t < 120:
            if all(lab.info(i).get('mm_status') == 'ok' for i in range(lab.n)):
                break
            time.sleep(0.5)
        else:
            raise RuntimeError('the nodes did not get mm_status ok in 120 s: %s' % [
                lab.info(i).get('mm_status') for i in range(lab.n)])
        rev = sh(['docker', 'run', '--rm', a.image, 'sh', '-c', 'echo $VALKEY_REV']).stdout.strip()
        cfg = {k: v for k, v in vars(a).items() if k != 'func'}
        cfg.update(rev=rev, ips=lab.ips, names=lab.names, aof_nodes=lab.aof, start=time.time(), dump_names=lab.sides)
        with open(os.path.join(self.run, 'config.json'), 'w') as f:
            json.dump(cfg, f, indent=1)
        self.mon = Monitor(self)
        self.mon.start()
        rnd = random.Random(a.seed)
        workers = []
        per_side = a.workers if not lab.nc else a.workers * lab.size
        for sd in range(len(lab.sides)):
            for w in range(per_side):
                workers.append(Worker(self, sd, w, False, rnd.getrandbits(32)))
            for w in range(1 if not lab.nc else lab.size):
                workers.append(Worker(self, sd, per_side + w, True, rnd.getrandbits(32)))
        cks = [Checkpointer(self, i) for i in range(lab.n)]
        nem = Nemesis(self, rnd.getrandbits(32))
        clk = ClockNemesis(self, rnd.getrandbits(32))
        for th in workers + cks:
            th.start()
        if a.faults:
            nem.start()
            if a.max_skew_ms > 0:
                clk.start()
        t_end = time.time() + a.duration
        last = time.time()
        while time.time() < t_end:
            time.sleep(1)
            if time.time() - last >= 60:
                last = time.time()
                n_ops = sum(len(w.ops) for w in workers)
                plog(self.run, 'load: %d ops, %.0f s left, statuses %s' % (n_ops, t_end - time.time(),
                                                                       dict(self.mon.statuses)))
        self.stop_nem.set()
        for th in (nem, clk):
            if th.is_alive():
                th.join(120)
        plog(self.run, 'faults stop: heal all')
        self.heal_all()
        time.sleep(a.tail)
        self.stop_load.set()
        for th in workers + cks:
            th.join(30)
        plog(self.run, 'load stop: %d ops' % sum(len(w.ops) for w in workers))
        hist = []
        for w in workers:
            hist.extend(w.ops)
        hist.sort(key=lambda o: o['ti'])
        with open(os.path.join(self.run, 'history.jsonl'), 'w') as f:
            for o in hist:
                f.write(json.dumps(o) + '\n')
        with open(os.path.join(self.run, 'events.json'), 'w') as f:
            json.dump({'events': lab.events, 'skew_log': lab.skew_log, 'aof': lab.aof,
                       'sentinels': {lab.names[c.i]: {'sent': c.sent, 'conf': c.conf} for c in cks}}, f)
        conv = self.converge()
        self.stop_mon.set()
        dumps = self.dump_all()
        with open(os.path.join(self.run, 'dumps.json'), 'w') as f:
            json.dump(dumps, f)
        conv['statuses'] = dict(self.mon.statuses)
        with open(os.path.join(self.run, 'converge.json'), 'w') as f:
            json.dump(conv, f, indent=1)
        self.save_info()
        return check.check_history(self.run, a.out)

    def save_info(self):
        for i in range(self.lab.n):
            path = self.lab.node_dir(i)
            try:
                c = self.lab.conn(i)
                text = c.cmd('INFO', 'everything')
                clients = c.cmd('CLIENT', 'LIST')
                c.close()
            except Exception as e:
                text, clients = 'error: %s' % e, ''
            with open(os.path.join(path, 'info.txt'), 'w') as f:
                f.write(text if isinstance(text, str) else text.decode(errors='replace'))
            with open(os.path.join(path, 'clients.txt'), 'w') as f:
                f.write(clients if isinstance(clients, str) else clients.decode(errors='replace'))
            p = sh(['docker', 'inspect', '-f', '{{.State.Running}} {{.State.ExitCode}} {{.RestartCount}}',
                    self.lab.cont[i]])
            with open(os.path.join(path, 'container-state.txt'), 'w') as f:
                f.write(p.stdout)

    def heal_all(self):
        lab = self.lab
        with lab.lock:
            lab.drops = set()
            lab.delay = {}
        for i in range(lab.n):
            if lab.skew[i]:
                lab.set_skew(i, 0)
        lab.event('skew', skews=list(lab.skew))
        for i in range(lab.n):
            if lab.paused[i]:
                lab.pause(i, False)
        for i in range(lab.n):
            if lab.down[i]:
                lab.start(i)
        lab.apply_net_all()
        lab.event('heal_all')

    def groups(self):
        lab = self.lab
        if not lab.nc:
            return [list(range(lab.n))]
        return [[c * lab.size + j for c in range(lab.nc)] for j in range(lab.size)]

    def digests(self):
        lab = self.lab
        out = []
        for i in range(lab.n):
            try:
                c = lab.conn(i, 30)
                d = c.cmd('DEBUG', 'DIGEST')
                inf = parse_info(c.cmd('INFO', 'multimaster'))
                c.close()
                out.append((d, inf.get('mm_digest'), inf.get('mm_status'), inf.get('mm_convergence_busy')))
            except (OSError, ConnectionError) as e:
                out.append(('ERR %s' % e, None, None, None))
        return out

    def equal_groups(self, ds, k):
        vals = {i: ds[i][k] for i in range(self.lab.n)}
        return check.groups_equal(vals, self.groups(), 'digest')[0]

    def converge(self):
        """Wait until all nodes have mm_status ok and the same DEBUG DIGEST and mm_digest (in each group of nodes that
        own the same slots) two times in a row, then the TTL wait and the DEBUG DIGEST again."""
        a = self.a

        def probe():
            ds = self.digests()
            ok = all(d[2] == 'ok' for d in ds) and self.equal_groups(ds, 0) and self.equal_groups(ds, 1)
            return ok, ds
        r = check.wait_converged(probe, a.converge_timeout, need=2, step=1.0)
        if r['ok']:
            ds = r['detail']
            plog(self.run, 'converged after %.1f s: digest %s' % (r['secs'], ds[0][0]))
            time.sleep(a.ttl_wait)
            ds2 = self.digests()
            return {'converged': True, 'seconds': r['secs'], 'digests': ds, 'after_ttl': ds2,
                    'after_ttl_equal': self.equal_groups(ds2, 0)}
        plog(self.run, 'NOT converged after %d s: %s' % (a.converge_timeout, r['detail']))
        time.sleep(a.ttl_wait)
        return {'converged': False, 'seconds': r['secs'], 'digests': r['detail'], 'after_ttl': self.digests()}

    def dump_all(self):
        """The key dump of each side: a node of a mesh, all nodes of a cluster."""
        lab = self.lab
        out = {}
        for i in range(lab.n):
            sd = lab.sides[lab.side_of[i]]
            d = out.setdefault(sd, {})
            try:
                d.update(check.dump_node(lab.conn(i, 60)))
            except (OSError, ConnectionError) as e:
                d['__error__'] = '%s: %s' % (lab.names[i], e)
        return out


def add_args(r):
    r.add_argument('--image', default=os.environ.get('MMTORTURE_IMAGE', 'valkey-mm:lab'),
                   help='lab image (mmtorture.py image), default MMTORTURE_IMAGE or valkey-mm:lab')
    r.add_argument('--nodes', type=int, default=3)
    r.add_argument('--clusters', type=int, default=0)
    r.add_argument('--cluster-size', type=int, default=3)
    r.add_argument('--duration', type=int, default=600)
    r.add_argument('--seed', type=int, default=1)
    r.add_argument('--aof', choices=['yes', 'no', 'mixed'], default='yes')
    r.add_argument('--out', default=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'runs'),
                   help='base directory of the run directories and of results.jsonl')
    r.add_argument('--name', default='', help='name of the run directory (default <time>-jepsen-<kind>-s<seed>)')
    r.add_argument('--workers', type=int, default=3)
    r.add_argument('--rate', type=float, default=60.0)
    r.add_argument('--op-timeout', type=float, default=5.0)
    r.add_argument('--reg-keys', type=int, default=30)
    r.add_argument('--sw-keys', type=int, default=4)
    r.add_argument('--ctr-keys', type=int, default=10)
    r.add_argument('--coll-keys', type=int, default=8)
    r.add_argument('--fields', type=int, default=12)
    r.add_argument('--max-skew-ms', type=int, default=3000)
    r.add_argument('--no-faults', dest='faults', action='store_false')
    r.add_argument('--fault-kinds', default='')
    r.add_argument('--tail', type=float, default=3.0)
    r.add_argument('--ttl-wait', type=float, default=12.0)
    r.add_argument('--converge-timeout', type=int, default=300)
    r.add_argument('--subnet', default='10.123.7', help='the first three octets of the /24 of the lab network')
    r.add_argument('--prefix', default='mmtj', help='prefix of the container and network names')
    r.add_argument('--server-args', default='')
    r.add_argument('--keep', action='store_true')
    r.add_argument('--info-every', type=float, default=0.0)


def run(a):
    """Run one seed. Return 0 PASS, 1 FAIL, 2 setup error, 3 harness error."""
    a.fault_kinds = [x for x in a.fault_kinds.split(',') if x]
    a.out = os.path.abspath(a.out)
    ok, ver = containers.docker_ok()
    if not ok:
        print('SETUP ERROR: docker: %s' % ver)
        return 2
    if not containers.image_exists(a.image):
        print('SETUP ERROR: no image %s (mmtorture.py image --src <valkey tree> --tag %s)' % (a.image, a.image))
        return 2
    kind = '%dc%d' % (a.clusters, a.cluster_size) if a.clusters else '%dn' % a.nodes
    name = a.name or '%s-jepsen-%s-s%d' % (time.strftime('%Y%m%d-%H%M%S'), kind, a.seed)
    run_dir = os.path.join(a.out, name)
    if os.path.exists(run_dir):
        shutil.rmtree(run_dir)
    os.makedirs(run_dir)
    h = Harness(a, run_dir)
    code = 2
    t0 = time.time()
    try:
        code = h.go()
    except Exception as e:
        plog(run_dir, 'harness error: %s\n%s' % (e, traceback.format_exc()))
        results.write_summary(run_dir, {'mode': 'jepsen', 'run': run_dir, 'verdict': 'ERROR', 'error': repr(e)},
                              'mmtorture jepsen %s\nresult: ERROR\n%s' % (run_dir, e))
        results.record(a.out, 'jepsen', run_dir, 'ERROR', t0, {'seed': a.seed, 'error': repr(e)})
        code = 3
    finally:
        h.stop_load.set()
        h.stop_nem.set()
        h.stop_mon.set()
        if not a.keep:
            h.lab.destroy()
    try:
        s = json.load(open(os.path.join(run_dir, 'summary.json')))
        progress('jepsen %s seed %d aof %s %d s exit %d: result %s; ops %s; registers %s lost %s stale %s garbage %s; '
                 'problems %s' % (kind, a.seed, a.aof, a.duration, code, s.get('verdict'),
                                  (s.get('stats') or {}).get('ops'), (s.get('counts') or {}).get('registers'),
                                  (s.get('counts') or {}).get('lost'), (s.get('counts') or {}).get('stale'),
                                  (s.get('counts') or {}).get('garbage'), s.get('n_problems')))
    except (OSError, ValueError):
        pass
    return code
