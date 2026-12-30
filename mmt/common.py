# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""Shared parts of all modes: the RESP2 client, INFO parsing, the cluster key slot, progress lines, shell calls."""
import os
import select
import socket
import ssl
import subprocess
import time

HOST = '127.0.0.1'
WAIT_STEP = 5.0


class RErr(str):
    """An error reply from the server."""


class AuthError(ConnectionError):
    """The server refused the user or the password. The text never has the password."""


def tls_context(ca, cert=None, key=None, verify_host=False):
    """Return the TLS context of a client: the server must have a certificate of the CA file ca, and the client sends
    cert and key (if given). With verify_host, the certificate must also have the host name or the IP address."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = bool(verify_host)
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_verify_locations(cafile=ca)
    if cert:
        ctx.load_cert_chain(cert, key)
    return ctx


class Conn:
    """Minimal RESP2 client with pipelining. connect_timeout is the timeout of the TCP connect, timeout the timeout of
    each read. With on_wait, a read waits in steps of WAIT_STEP seconds and calls on_wait(seconds waited) after each
    step without data; on_wait can stop the wait with an exception. tls is an ssl.SSLContext (see tls_context) or None.
    auth is a (user, password) pair or None; an empty user is the default user. A refused AUTH raises AuthError."""

    def __init__(self, host, port, timeout=30.0, on_wait=None, connect_timeout=5.0, tls=None, auth=None):
        self.buf = bytearray()
        self.p = 0
        self.on_wait = None
        self.s = socket.create_connection((host, port), timeout=connect_timeout)
        try:
            self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if tls is not None:
                self.s = tls.wrap_socket(self.s, server_hostname=host)
            if auth is not None:
                user, password = auth
                r = self.cmd('AUTH', user, password) if user else self.cmd('AUTH', password)
                if isinstance(r, RErr):
                    raise AuthError('AUTH refused by %s:%s: %s' % (host, port, r.split(' ', 1)[0]))
            self.s.settimeout(timeout)
        except BaseException:
            self.close()
            raise
        self.on_wait = on_wait

    def readable(self, timeout):
        """Return True if a read has data in at most timeout seconds. TLS can hold data that select() does not see."""
        if len(self.buf) > self.p or (isinstance(self.s, ssl.SSLSocket) and self.s.pending()):
            return True
        return bool(select.select([self.s], [], [], max(0.0, timeout))[0])

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass

    def settimeout(self, t):
        self.s.settimeout(t)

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
        if self.on_wait is not None:
            t0 = time.monotonic()
            while not (isinstance(self.s, ssl.SSLSocket) and self.s.pending()) and \
                    not select.select([self.s], [], [], WAIT_STEP)[0]:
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
        if t == b'_':
            return None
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
    """Return the fields of an INFO reply as a dict."""
    d = {}
    for ln in (text or '').splitlines():
        if ':' in ln and not ln.startswith('#'):
            k, v = ln.split(':', 1)
            d[k.strip()] = v.strip()
    return d


def num(v, default=0):
    """Return v as an int, else as a float, else default."""
    try:
        return int(v)
    except (TypeError, ValueError):
        try:
            return float(v)
        except (TypeError, ValueError):
            return default


def pct(vals, p):
    """Return the value at the fraction p (0..1) of the sorted values, or 0.0 for no values."""
    if not vals:
        return 0.0
    v = sorted(vals)
    return v[min(len(v) - 1, int(len(v) * p))]


def ts():
    return time.strftime('%Y-%m-%d %H:%M:%S')


def _crc_table():
    tab = []
    for i in range(256):
        c = i << 8
        for _ in range(8):
            c = ((c << 1) ^ 0x1021) if c & 0x8000 else (c << 1)
        tab.append(c & 0xffff)
    return tab


CRC_TAB = _crc_table()


def key_slot(key):
    """Return the cluster slot of a key: CRC16 (XMODEM) of the hash tag or of the key, modulo 16384."""
    k = key.encode() if isinstance(key, str) else key
    s = k.find(b'{')
    if s >= 0:
        e = k.find(b'}', s + 1)
        if e > s + 1:
            k = k[s + 1:e]
    crc = 0
    for b in k:
        crc = ((crc << 8) & 0xffff) ^ CRC_TAB[((crc >> 8) ^ b) & 0xff]
    return crc % 16384


def slot_ranges(shards):
    """Return the (first, last) slot of each of the shards, the same split as all modes use."""
    out = []
    start = 0
    for j in range(shards):
        end = (j + 1) * 16384 // shards - 1
        out.append((start, end))
        start = end + 1
    return out


def progress_file():
    return os.environ.get('MMTORTURE_LOG')


def progress_tag():
    return os.environ.get('MMTORTURE_TAG') or 'mmtorture'


def progress(msg, echo=False):
    """Append one progress line '<time> <tag>: <msg>' to the file in MMTORTURE_LOG (if set). The tag is MMTORTURE_TAG,
    default 'mmtorture'. With echo, also print the line."""
    line = '%s %s: %s' % (ts(), progress_tag(), msg)
    path = progress_file()
    if path:
        try:
            with open(path, 'a') as f:
                f.write(line + '\n')
        except OSError:
            pass
    if echo:
        print(line, flush=True)


def sh(args, check=False, timeout=60, capture=True):
    """Run a command. With check, raise RuntimeError on a non-zero exit. Return the CompletedProcess."""
    p = subprocess.run(list(args), capture_output=capture, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError('%s: %s' % (' '.join(str(x) for x in args), ((p.stderr or p.stdout) or '').strip()))
    return p


def port_free(port, host=HOST):
    """Return True if nothing listens on host:port. The check binds the port and does not connect to it."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        s.close()
