# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Docker parts of the jepsen and wan modes: the lab image, networks, containers, and the network faults (iptables
and tc netem inside the netns of a container, which needs --cap-add NET_ADMIN)."""
import os
import shutil
import subprocess
import tempfile

from .common import sh

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCKERFILE_DIR = os.path.join(HERE, 'docker')


def docker_ok():
    """Return (True, version) if the docker CLI works, else (False, the error)."""
    try:
        p = sh(['docker', 'version', '--format', '{{.Server.Version}}'], timeout=20)
    except (OSError, subprocess.SubprocessError) as e:
        return False, str(e)
    if p.returncode != 0:
        return False, (p.stderr or p.stdout).strip()
    return True, p.stdout.strip()


def image_exists(image):
    return sh(['docker', 'image', 'inspect', image]).returncode == 0


def image_rev(image):
    """Return the VALKEY_REV label of the image (the source revision of the binaries), or ''."""
    p = sh(['docker', 'image', 'inspect', '-f', '{{index .Config.Labels "org.opencontainers.image.revision"}}', image])
    return p.stdout.strip() if p.returncode == 0 else ''


def build_image(src, tag, base='ubuntu:26.04'):
    """Build the lab image from a Valkey source tree with built binaries: src/valkey-server, src/valkey-cli and the
    clock skew shim of the test suite (tests/helpers/clock_skew.c, compiled here). The binaries come from the host, so
    the base image must have the glibc of the host. iptables and iproute2 are in the image. Return the revision."""
    srv = os.path.join(src, 'src', 'valkey-server')
    cli = os.path.join(src, 'src', 'valkey-cli')
    shim = os.path.join(src, 'tests', 'helpers', 'clock_skew.c')
    for f in (srv, cli, shim):
        if not os.path.exists(f):
            raise RuntimeError('missing %s (build the source first)' % f)
    rev = ''
    p = sh(['git', '-C', src, 'rev-parse', '--short=9', 'HEAD'])
    if p.returncode == 0:
        rev = p.stdout.strip()
        if sh(['git', '-C', src, 'diff', '--quiet', 'HEAD']).returncode != 0:
            rev += '-dirty'
    stage = tempfile.mkdtemp(prefix='mmtorture-image-')
    try:
        for f in (srv, cli, os.path.join(DOCKERFILE_DIR, 'Dockerfile')):
            shutil.copy(f, stage)
        sh(['cc', '-O2', '-shared', '-fPIC', '-o', os.path.join(stage, 'clock_skew.so'), shim, '-ldl'], check=True)
        sh(['docker', 'build', '-q', '--build-arg', 'BASE=%s' % base, '--build-arg', 'VALKEY_REV=%s' % (rev or 'unknown'),
            '-t', tag, stage], check=True, timeout=1800)
    finally:
        shutil.rmtree(stage, ignore_errors=True)
    return rev


def containers_with_prefix(prefix):
    names = sh(['docker', 'ps', '-a', '--format', '{{.Names}}']).stdout.split()
    return [x for x in names if x.startswith(prefix + '-')]


def remove_containers(names):
    if names:
        sh(['docker', 'rm', '-f', '-v'] + list(names), timeout=120)


def networks():
    return sh(['docker', 'network', 'ls', '--format', '{{.Name}}']).stdout.split()


def network_subnets():
    """Return {network name: [subnets]} of all docker networks."""
    out = {}
    for nm in networks():
        p = sh(['docker', 'network', 'inspect', '-f', '{{range .IPAM.Config}}{{.Subnet}} {{end}}', nm])
        out[nm] = p.stdout.split()
    return out


def ensure_network(name, subnet, internal=False):
    if name in networks():
        return
    a = ['docker', 'network', 'create', '--subnet', subnet]
    if internal:
        a.append('--internal')
    sh(a + [name], check=True)


def remove_network(name):
    if name in networks():
        sh(['docker', 'network', 'rm', name])


def dexec(container, script, timeout=30):
    """Run a shell script as root in the container."""
    return sh(['docker', 'exec', '-u', '0', container, 'sh', '-c', script], timeout=timeout)


def netem_args(delay_ms=0, jitter_ms=0, normal=False, loss='', rate='', limit=0):
    """Return the arguments of 'tc qdisc ... netem' for a delay with jitter, a loss and a rate."""
    a = []
    if delay_ms:
        a += ['delay', '%dms' % delay_ms]
        if jitter_ms:
            a += ['%dms' % jitter_ms]
            if normal:
                a += ['distribution', 'normal']
    if loss and loss not in ('0', '0%'):
        a += ['loss', loss]
    if rate and rate != '0':
        a += ['rate', rate]
    if limit:
        a += ['limit', str(limit)]
    return a


def container_running(container):
    return sh(['docker', 'inspect', '-f', '{{.State.Running}}', container]).stdout.strip() == 'true'
