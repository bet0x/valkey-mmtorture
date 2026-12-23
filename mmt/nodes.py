# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Start and stop of local valkey-server processes: the one node control of the torture, soak and tool modes."""
import os
import signal
import subprocess
import time

from .common import HOST, Conn, RErr, parse_info


def pid_is_node(pid, port):
    """Return True if process pid runs valkey-server with a title that contains :<port>."""
    try:
        with open('/proc/%d/cmdline' % pid, 'rb') as f:
            title = f.read()
    except OSError:
        return False
    return b'valkey-server' in title and (b':%d' % port) in title


def find_pid(port, old=0):
    """Return the pid of the valkey-server process of the port, from the process titles in /proc, or 0. The server sets
    its title before it opens its port and before it loads its data. The pid old (a killed process of the node that can
    still exit) does not count."""
    for d in os.listdir('/proc'):
        if d.isdigit() and int(d) != old and pid_is_node(int(d), port):
            return int(d)
    return 0


def start_state(port, host=HOST):
    """Return the state of a starting node: 'up' when it answers PING with PONG, 'loading' when it answers LOADING,
    else a text that tells why there is no PONG."""
    try:
        c = Conn(host, port, 3, connect_timeout=3)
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


class LocalNode:
    """One local valkey-server process. args are the server arguments after the binary; they must contain
    '--daemonize yes' and '--port <port>'. start() runs the server and waits until it answers PING with PONG; stop()
    sends SHUTDOWN NOSAVE and kills the process if it does not stop."""

    def __init__(self, name, port, node_dir, server_bin, args):
        self.name = name
        self.port = port
        self.dir = node_dir
        self.server_bin = server_bin
        self.args = [str(x) for x in args]
        self.pid = 0
        self.log = os.path.join(node_dir, 'log')

    def start(self, node_wait=300, log=print):
        """Start the node and wait until it answers PING with PONG. A node that does not accept connections yet, or
        that answers LOADING while it loads its RDB or AOF, is starting: the wait continues for at most node_wait
        seconds. The wait fails at once when the process of the node stops, or when no process of the node is found
        15 s after the start."""
        os.makedirs(self.dir, exist_ok=True)
        p = subprocess.run([self.server_bin] + self.args, capture_output=True, text=True)
        if p.returncode != 0:
            raise RuntimeError('start %s failed: %s' % (self.name, p.stderr or p.stdout))
        old = self.pid
        t = logged = time.time()
        pid = 0
        while True:
            if not pid:
                pid = find_pid(self.port, old)
            state = start_state(self.port)
            waited = time.time() - t
            if state == 'up':
                break
            if pid and not pid_is_node(pid, self.port):
                raise RuntimeError('node %s stopped %.1f s after its start (pid %d, last state: %s), see %s' % (
                    self.name, waited, pid, state, self.log))
            if not pid and waited >= 15:
                raise RuntimeError('node %s has no valkey-server process %.1f s after its start (last state: %s), '
                                   'see %s' % (self.name, waited, state, self.log))
            if waited >= node_wait:
                raise RuntimeError('node %s did not answer PING with PONG in %.0f s (node wait %d), last state: '
                                   '%s' % (self.name, waited, node_wait, state))
            if time.time() - logged >= 15:
                logged = time.time()
                log('start of node %s: %s after %.0f s. The wait continues, at most %d s.' % (
                    self.name, state, waited, node_wait))
            time.sleep(0.1)
        self.pid = pid or find_pid(self.port, old)
        if time.time() - t >= 15:
            log('node %s answers PONG %.1f s after its start' % (self.name, time.time() - t))
        return self.pid

    def running(self):
        """Return True if the process that start() found still runs (the title check ignores a reused pid)."""
        return bool(self.pid) and pid_is_node(self.pid, self.port)

    def answers(self):
        try:
            c = Conn(HOST, self.port, 3, connect_timeout=3)
            r = c.cmd('PING')
            c.close()
            return r == 'PONG'
        except (OSError, ConnectionError):
            return False

    def send_shutdown(self):
        try:
            c = Conn(HOST, self.port, 5, connect_timeout=5)
            c.send([['SHUTDOWN', 'NOSAVE']])
            c.close()
        except (OSError, ConnectionError):
            pass

    def kill(self, sig=signal.SIGKILL):
        if self.pid:
            try:
                os.kill(self.pid, sig)
            except OSError:
                pass

    def stop(self, wait=10.0, log=None):
        """SHUTDOWN NOSAVE, wait up to wait seconds, then kill -9."""
        stop_nodes([self], wait, log)


def stop_nodes(nodes, wait=10.0, log=None):
    """Send SHUTDOWN NOSAVE to all nodes, wait up to wait seconds for their processes, and kill -9 the processes that
    still run."""
    for n in nodes:
        n.send_shutdown()
    t = time.time()
    while time.time() - t < wait and any(n.running() for n in nodes):
        time.sleep(0.1)
    for n in nodes:
        if n.running():
            if log:
                log('node %s did not stop after SHUTDOWN in %.0f s: kill -9 of pid %d' % (n.name, wait, n.pid))
            n.kill()


def node_info(port, section='everything'):
    c = Conn(HOST, port, 10)
    try:
        return parse_info(c.cmd('INFO', section))
    finally:
        c.close()
