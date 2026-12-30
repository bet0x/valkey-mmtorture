# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Remote mode: load and check of multi-master nodes that run on other hosts. The mode starts no node and makes no
fault: the operator does both. An inventory file gives the nodes, the replicas, the TLS files and the password file.

  mmtorture.py remote status --inventory F
  mmtorture.py remote load --inventory F --site NAME --run ID --duration S --rate N [options]
  mmtorture.py remote check --inventory F --history F1 F2 F3 [options]

Exit codes: status 0 all nodes are good, 1 a node is not. load 0 the load ran to its end. check 0 PASS, 1 FAIL (a
lost write or a difference), 4 CHECK (no loss is proven, but there is a doubtful case). All: 2 setup or usage error,
3 internal error.
"""
import argparse
import json
import os
import re
import sys

from .common import AuthError, Conn, RErr, num, parse_info, tls_context

NAME_RE = re.compile(r'^[A-Za-z0-9_-]+$')


class SetupError(Exception):
    """The inventory, an option or a file is not correct."""


class Inventory:
    """The nodes of an inventory file. connect() opens a connection to one of them with TLS and the password. The
    password stays in this object: repr(), the summaries and the errors never show it. A relative file name is
    relative to the directory of the inventory."""

    def __init__(self, path, verify_host=False):
        try:
            with open(path) as f:
                d = json.load(f)
        except (OSError, ValueError) as e:
            raise SetupError('inventory %s: %s' % (path, e))
        base = os.path.dirname(os.path.abspath(path))
        self.sites = d.get('sites') if isinstance(d, dict) else None
        if not isinstance(self.sites, list) or not self.sites:
            raise SetupError('inventory %s: "sites" is empty' % path)
        self.names = []
        self.addr = {}
        for s in self.sites:
            name = s.get('name') if isinstance(s, dict) else None
            if not isinstance(name, str) or not NAME_RE.match(name) or name in self.names:
                raise SetupError('inventory %s: a site name must be unique and match %s' % (path, NAME_RE.pattern))
            if 'node' not in s:
                raise SetupError('inventory %s: site %s has no "node"' % (path, name))
            self.names.append(name)
            for role in ('node', 'replica'):
                if s.get(role):
                    try:
                        self.addr[(name, role)] = (s[role]['host'], int(s[role].get('port', 6379)))
                    except (KeyError, TypeError, ValueError):
                        raise SetupError('inventory %s: site %s: bad "%s"' % (path, name, role))
        self.tls = None
        t = d.get('tls')
        try:
            if t:
                fn = {k: os.path.join(base, t[k]) for k in ('ca', 'cert', 'key') if t.get(k)}
                self.tls = tls_context(fn['ca'], fn.get('cert'), fn.get('key'), verify_host)
        except (OSError, KeyError) as e:
            raise SetupError('TLS files of the inventory: %s' % e)
        self._auth = None
        a = d.get('auth')
        if a and a.get('password_file'):
            try:
                with open(os.path.join(base, a['password_file'])) as f:
                    self._auth = (a.get('user') or '', f.read().strip('\r\n'))
            except OSError as e:
                raise SetupError('password file: %s' % e)

    def connect(self, site, role='node', timeout=10.0, connect_timeout=5.0):
        host, port = self.addr[(site, role)]
        return Conn(host, port, timeout, connect_timeout=connect_timeout, tls=self.tls, auth=self._auth)

    def members(self):
        """Return the (site, role) pairs: all nodes, then all replicas."""
        return [(n, r) for r in ('node', 'replica') for n in self.names if (n, r) in self.addr]


def label(member):
    return '%s/%s' % member


def member_info(c):
    """Return the INFO fields that all subcommands use."""
    r = c.cmd('INFO', 'server', 'replication', 'multimaster')
    if isinstance(r, RErr):
        raise ConnectionError(str(r))
    return parse_info(r)


def link_fields(value):
    """Return the fields of a master_<n> or slave<n> line as a dict."""
    return dict(x.split('=', 1) for x in value.split(',') if '=' in x)


def replica_behind(primary, replica):
    """Return the bytes of the stream that a replica does not have yet, or None if its link is down."""
    if replica.get('master_link_status') != 'up':
        return None
    return max(0, num(primary.get('master_repl_offset')) - num(replica.get('slave_repl_offset')))


def status(inv):
    """Print one block for each node and replica. Return True if all are reachable and good."""
    infos = {}
    good = True
    for m in inv.members():
        try:
            c = inv.connect(*m)
            infos[m] = member_info(c)
            c.close()
        except (OSError, ConnectionError) as e:
            infos[m] = None
            good = False
            print('%-22s %s:%s DOWN %s' % ((label(m),) + inv.addr[m] + (e,)))
            continue
        d = infos[m]
        print('%-22s %s:%s version %s (%s) up %ss' % (
            (label(m),) + inv.addr[m] + (d.get('valkey_version'), d.get('redis_git_sha1'),
                                         d.get('uptime_in_seconds'))))
        if m[1] == 'node':
            ok = d.get('mm_status') == 'ok' and d.get('mm_synced') == '1' and d.get('multi_master') == '1'
            print('  multi-master node: mm_status %s, synced %s, peers %s of %s, pending frames %s, flow hold %s, '
                  'mm_digest %s' % (d.get('mm_status', '-'), d.get('mm_synced', '-'),
                                    d.get('mm_peers_connected', '-'), d.get('mm_peers_configured', '-'),
                                    d.get('mm_pending_frames', '-'), d.get('mm_flow_holding', '-'),
                                    d.get('mm_digest', '-')))
            digests = {}
            for k, v in d.items():
                if re.match(r'^mm_origin_\d+$', k):
                    f = link_fields(v)
                    digests[f.get('id')] = f.get('digest')
            for k, v in sorted(d.items()):
                if re.match(r'^master_\d+$', k):
                    f = link_fields(v)
                    print('  link to %s:%s: %s, last input %ss ago, lag %s ms, pending %s, round trip %.1f ms, '
                          'digest %s' % (
                        f.get('host'), f.get('port'), f.get('state'), f.get('last_io_seconds_ago'),
                        f.get('replay_lag_ms'), f.get('replay_pending_frames'), num(f.get('clock_rtt_us')) / 1000.0,
                        digests.get(f.get('origin'), '-')))
        else:
            p = infos.get((m[0], 'node'))
            behind = replica_behind(p, d) if p else None
            ok = d.get('master_link_status') == 'up'
            print('  replica of %s:%s: link %s, last input %ss ago, %s bytes behind, mm_digest %s' % (
                d.get('master_host'), d.get('master_port'), d.get('master_link_status'),
                d.get('master_last_io_seconds_ago'), '-' if behind is None else behind, d.get('mm_digest', '-')))
        good = good and ok
    ds = {d.get('mm_digest') for d in infos.values() if d and d.get('mm_digest')}
    print('mm_digest: %s' % ('the same on all' if len(ds) == 1 else '%d values (normal during a load)' % len(ds)))
    print('status: %s' % ('GOOD' if good else 'NOT GOOD'))
    return good


def parser():
    p = argparse.ArgumentParser(prog='mmtorture.py remote', description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest='sub', metavar='status|load|check')
    sub.required = True
    for name in ('status', 'load', 'check'):
        q = sub.add_parser(name, formatter_class=argparse.ArgumentDefaultsHelpFormatter)
        q.add_argument('--inventory', required=True, help='inventory file (JSON)')
        q.add_argument('--tls-verify-host', action='store_true',
                       help='the server certificate must also have the host of the inventory')
        if name == 'load':
            from . import remote_load
            remote_load.add_args(q)
        elif name == 'check':
            from . import remote_check
            remote_check.add_args(q)
    return p


def run(argv):
    a = parser().parse_args(argv)
    try:
        inv = Inventory(a.inventory, a.tls_verify_host)
        if a.sub == 'status':
            return 0 if status(inv) else 1
        if a.sub == 'load':
            from . import remote_load
            return remote_load.run(a, inv)
        from . import remote_check
        return remote_check.run(a, inv)
    except (SetupError, AuthError) as e:
        print('error: %s' % e, file=sys.stderr)
        return 2
    except Exception:
        import traceback
        traceback.print_exc()
        return 3
