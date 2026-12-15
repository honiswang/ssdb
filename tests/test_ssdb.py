# encoding=utf-8
"""
Regression tests for ssdb-server.

Usage:
    ssdb-server /path/to/ssdb.conf &
    python3 tests/test_ssdb.py [host] [port]

The tests cover the bugs that were fixed:
    * integer overflow in incr/decr/hincr/zincr must not kill the server
    * slaveof with too few arguments must not kill the server
    * an invalid zset score must be rejected
    * utf-8 values survive the round trip
"""
import os, sys, threading, socket

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'api', 'python'))
from SSDB import SSDB

HOST = sys.argv[1] if len(sys.argv) > 1 else '127.0.0.1'
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 8888

failed = []

def check(name, got, want):
    ok = (got == want)
    print('%-52s %s' % (name, 'ok' if ok else 'FAIL'))
    if not ok:
        print('    got : %r' % (got,))
        print('    want: %r' % (want,))
        failed.append(name)
    return ok

def encode(args):
    """one request of the ssdb protocol, terminated by an empty line"""
    parts = []
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        parts.append(str(len(a)).encode() + b'\n' + a)
    return b'\n'.join(parts) + b'\n\n'

def pipeline_incr(key, n, errors):
    """sends n increments in one batch, like a client that pipelines"""
    try:
        s = socket.create_connection((HOST, PORT), 10)
        s.settimeout(30)
        payload = b''
        for i in range(n):
            payload += encode(['incr', key, '1'])
        s.sendall(payload)
        buf = b''
        got = 0
        while got < n * 2:
            while b'\n' not in buf:
                d = s.recv(65536)
                if not d:
                    break
                buf += d
            if b'\n' not in buf:
                break
            i = buf.index(b'\n')
            line, buf = buf[:i], buf[i+1:]
            if not line.strip():
                continue
            ln = int(line)
            while len(buf) < ln + 1:
                buf += s.recv(65536)
            buf = buf[ln:]
            if buf[:1] == b'\n':
                buf = buf[1:]
            got += 1
        s.close()
    except Exception as e:
        errors.append(repr(e))

def test_concurrent_incr():
    """the increments of a counter must not get lost"""
    c = SSDB(HOST, PORT)
    c.request('set', ['t_conc', '0'])
    clients, per = 8, 500
    errors = []
    ths = [threading.Thread(target=pipeline_incr, args=('t_conc', per, errors))
           for _ in range(clients)]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    r = c.request('get', ['t_conc'])
    check('no lost updates (%d clients x %d incr)' % (clients, per),
          r.data, str(clients * per))
    check('no errors during the concurrent run', errors, [])
    c.close()

def test_pipelined_read_write():
    """reads pipelined with a write: the write must not overtake them"""
    n = 200
    s = socket.create_connection((HOST, PORT), 10)
    s.settimeout(30)
    buf = b''
    bad = 0
    for i in range(n):
        key = 't_prw%d' % i
        old = 'old%d' % i
        new = 'new%d' % i
        # the old value, written synchronously
        s.sendall(encode(['set', key, old]))
        got = read_packet(s, buf)
        buf = got[1]
        # get (old), set (new), get (new) in one batch
        s.sendall(encode(['get', key]) + encode(['set', key, new]) + encode(['get', key]))
        got = []
        buf_tmp = buf
        while len(got) < 6:
            r = read_packet(s, buf_tmp)
            if not r[0]:
                break
            got.extend(r[0])
            buf_tmp = r[1]
        buf = buf_tmp
        if len(got) < 6 or got[1] != old or got[5] != new:
            bad += 1
            if bad <= 3:
                print('   violated: round %d got=%r want %r / %r' % (i, got, old, new))
    s.close()
    check('pipelined read/write keeps the order', bad, 0)

def read_packet(s, buf):
    """reads one response (a list of records), returns (records, buffer)"""
    out = []
    while True:
        while b'\n' not in buf:
            d = s.recv(65536)
            if not d:
                return out, buf
            buf += d
        i = buf.index(b'\n')
        line, buf = buf[:i], buf[i + 1:]
        if not line.strip():
            if out:
                return out, buf
            continue
        ln = int(line)
        while len(buf) < ln + 1:
            buf += s.recv(65536)
        out.append(buf[:ln].decode())
        buf = buf[ln:]
        if buf[:1] == b'\n':
            buf = buf[1:]

def test_read_your_writes():
    """a read must see the write that was sent before it on the same connection"""
    c = SSDB(HOST, PORT)
    s = socket.create_connection((HOST, PORT), 10)
    s.settimeout(30)
    buf = b''
    bad_raw = 0
    for i in range(200):
        key = 't_ryw%d' % i
        val = 'v%d' % i
        s.sendall(encode(['set', key, val]) + encode(['get', key]))
        got = []
        while len(got) < 4:
            while b'\n' not in buf:
                d = s.recv(65536)
                if not d:
                    break
                buf += d
            i2 = buf.index(b'\n')
            line, buf = buf[:i2], buf[i2 + 1:]
            if not line.strip():
                continue
            ln = int(line)
            while len(buf) < ln + 1:
                buf += s.recv(65536)
            got.append(buf[:ln].decode())
            buf = buf[ln:]
            if buf[:1] == b'\n':
                buf = buf[1:]
        if got[3] != val:
            bad_raw += 1
    s.close()
    check('read-after-write on the same connection', bad_raw, 0)
    c.close()

def test_pipelined_order():
    """the answers of a pipelined batch must come back in order"""
    c = SSDB(HOST, PORT)
    n = 200
    for i in range(n):
        c.request('set', ['t_pipe%d' % i, 'pv%d' % i])
    s = socket.create_connection((HOST, PORT), 10)
    s.settimeout(30)
    payload = b''
    for i in range(n):
        payload += encode(['get', 't_pipe%d' % i])
    s.sendall(payload)
    buf = b''
    vals = []
    while len(vals) < n * 2:
        while b'\n' not in buf:
            d = s.recv(65536)
            if not d:
                break
            buf += d
        if b'\n' not in buf:
            break
        i = buf.index(b'\n')
        line, buf = buf[:i], buf[i+1:]
        if not line.strip():
            continue
        ln = int(line)
        while len(buf) < ln + 1:
            buf += s.recv(65536)
        vals.append(buf[:ln].decode())
        buf = buf[ln:]
        if buf[:1] == b'\n':
            buf = buf[1:]
    s.close()
    got = vals[1::2]
    check('pipelined answers keep their order', got, ['pv%d' % i for i in range(n)])
    c.close()

def main():
    c = SSDB(HOST, PORT)

    print('--- integer overflow must be rejected ---')
    c.request('set', ['t_max', '9223372036854775807'])
    r = c.request('incr', ['t_max', '1'])
    check('incr on INT64_MAX', (r.code, r.message), ('error', 'value is not an integer or out of range'))
    r = c.request('get', ['t_max'])
    check('value unchanged', r.data, '9223372036854775807')

    c.request('set', ['t_big', '99999999999999999999999999'])
    r = c.request('incr', ['t_big', '1'])
    check('incr on 26 digits', r.code, 'error')

    c.request('set', ['t_nan', 'abc'])
    r = c.request('incr', ['t_nan', '1'])
    check('incr on a non number', r.code, 'error')

    c.request('set', ['t_min', '-9223372036854775808'])
    r = c.request('decr', ['t_min', '1'])
    check('decr on INT64_MIN', r.code, 'error')

    c.request('hset', ['t_h', 'f', '9223372036854775807'])
    r = c.request('hincr', ['t_h', 'f', '1'])
    check('hincr on INT64_MAX', r.code, 'error')

    c.request('zset', ['t_z', 'm', '9223372036854775807'])
    r = c.request('zincr', ['t_z', 'm', '1'])
    check('zincr on INT64_MAX', r.code, 'error')

    print('--- a normal counter still works ---')
    c.request('set', ['t_ok', '41'])
    r = c.request('incr', ['t_ok', '1'])
    check('incr', r.data, 42)

    print('--- invalid zset score ---')
    r = c.request('zset', ['t_z2', 'm', 'not-a-number'])
    check('zset with an invalid score', r.code, 'error')

    print('--- slaveof with too few arguments ---')
    r = c.request('slaveof', ['id1', HOST])
    check('slaveof with 3 arguments', r.code, 'client_error')
    r = c.request('slaveof', ['id1'])
    check('slaveof with 2 arguments', r.code, 'client_error')

    print('--- the server is still alive ---')
    r = c.request('ping')
    check('ping', r.code, 'ok')

    print('--- utf-8 round trip ---')
    c.request('set', ['t_cn', '中文值'])
    r = c.request('get', ['t_cn'])
    check('utf-8 value', r.data, '中文值')

    c.close()

    print('--- group commit ---')
    test_concurrent_incr()
    test_pipelined_order()
    test_read_your_writes()
    test_pipelined_read_write()

    print()
    if failed:
        print('FAILED: %d' % len(failed))
        for f in failed:
            print('  - %s' % f)
        return 1
    print('ALL TESTS PASSED')
    return 0

if __name__ == '__main__':
    sys.exit(main())
