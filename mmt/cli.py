# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""The command line of mmtorture.py: one mode for each kind of lab run.

  mmtorture.py torture [options]        local MM nodes, mixed load, model and key checks (and --bench)
  mmtorture.py soak --topology mesh|cluster --base-port P [options]
                                        hours of load on local nodes, checks each 60 s, link kills, memory slopes
  mmtorture.py jepsen [options]         partitions, kills, pauses and clock skew in docker; history check
  mmtorture.py wan <scenario> <profile> [key=value ...] [options]
                                        WAN links (tc netem) in docker: steady, cut, restart, fullsync, flow
  mmtorture.py remote status|load|check --inventory F [options]
                                        load and check of nodes on other hosts (TLS, password)
  mmtorture.py check RUN                check the history of a jepsen run again
  mmtorture.py image --src TREE --tag T build the lab image of the jepsen and wan modes
  mmtorture.py tool <name> ...          helpers (report, keydiff, opsof, opsplit, ttlwatch, edgettl, opttl, aofgrep,
                                        holds, wantable)

Without a mode name ('mmtorture.py --topology mesh ...') the torture mode runs, as before.
"""
import argparse
import os
import sys

MODES = ('torture', 'soak', 'jepsen', 'wan', 'remote', 'check', 'image', 'tool')


def main(argv, torture_main, port_min, port_max):
    if argv and argv[0] in ('-h', '--help', 'help'):
        print(__doc__)
        return 0
    if not argv or argv[0] not in MODES:
        return torture_main(argv)
    mode, rest = argv[0], argv[1:]
    if mode == 'torture':
        return torture_main(rest)
    if mode == 'soak':
        from . import soak
        p = argparse.ArgumentParser(prog='mmtorture.py soak', description=soak.__doc__,
                                    formatter_class=argparse.RawDescriptionHelpFormatter)
        soak.add_args(p)
        return soak.run(p.parse_args(rest), port_min, port_max)
    if mode == 'jepsen':
        from . import jepsen
        p = argparse.ArgumentParser(prog='mmtorture.py jepsen', description=jepsen.__doc__,
                                    formatter_class=argparse.RawDescriptionHelpFormatter)
        jepsen.add_args(p)
        return jepsen.run(p.parse_args(rest))
    if mode == 'wan':
        from . import wan
        p = argparse.ArgumentParser(prog='mmtorture.py wan', description=wan.__doc__,
                                    formatter_class=argparse.RawDescriptionHelpFormatter)
        wan.add_args(p)
        return wan.run(p.parse_args(rest))
    if mode == 'remote':
        from . import remote
        return remote.run(rest)
    if mode == 'check':
        from . import check
        p = argparse.ArgumentParser(prog='mmtorture.py check')
        p.add_argument('run', help='run directory of a jepsen run')
        a = p.parse_args(rest)
        return check.check_history(os.path.abspath(a.run))
    if mode == 'image':
        from . import containers
        p = argparse.ArgumentParser(prog='mmtorture.py image', description=containers.build_image.__doc__)
        p.add_argument('--src', required=True, help='Valkey source tree with built src/valkey-server, src/valkey-cli')
        p.add_argument('--tag', default=os.environ.get('MMTORTURE_IMAGE', 'valkey-mm:lab'))
        p.add_argument('--base', default='ubuntu:26.04', help='base image with the glibc of the host')
        a = p.parse_args(rest)
        rev = containers.build_image(os.path.abspath(a.src), a.tag, a.base)
        print('image %s rev %s' % (a.tag, rev))
        return 0
    from . import tools
    return tools.main(rest)


def run(argv, torture_main, port_min, port_max):
    sys.exit(main(argv, torture_main, port_min, port_max))
