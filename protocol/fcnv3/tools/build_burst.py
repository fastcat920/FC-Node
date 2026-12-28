#!/usr/bin/env python3
"""Build/test an opt-in FCN experiment without changing go.mod or the module cache.

Run from the Go module root, for example
    python3 fcnv3/tools/build_burst.py build ./tools/fcn-v3-server
Regular builds keep the application-level fallback. The extra receive capacity
is never active unless a particular v3.2-F association requests it.
"""
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

MODULE = "github.com/metacubex/quic-go"
VERSION = "v0.61.1-0.20260727080200-2548683b76f4"
PINS = {
    "connection.go": "3d160365e49d20c53a4d427b4d75bc232724497622f8626446a032d7fba48c97",
    "datagram_queue.go": "7728bd03eb7f58a7bdf94c04d6a35ee4d24038feaf71aebca46375a017f465d4",
    "http3/state_tracking_stream.go": "255abc2bf02b76d3009b29b9202ed53408b66d6737cd927cfd05098090dfef47",
}

# A QUIC connection can carry several associations. Keep its original
# receive limit until the first reservation and restore it on the last
# release. No pruning, preallocation, or change to the send queue.
QUIC = '''
// ReserveDatagramBurst is local to an FCN experimental build.
func (c *Conn) ReserveDatagramBurst() func() {
	q := c.datagramQueue
	if q == nil {
		return nil
	}
	// Do not hold a receive lock while taking another one.
	c.receivedPacketMx.Lock()
	c.fcnReaders++
	c.receivedPacketMx.Unlock()
	q.rcvMx.Lock()
	q.burstReaders++
	q.rcvMx.Unlock()
	return sync.OnceFunc(func() {
		q.rcvMx.Lock()
		q.burstReaders--
		q.rcvMx.Unlock()
		c.receivedPacketMx.Lock()
		c.fcnReaders--
		c.receivedPacketMx.Unlock()
	})
}
'''

HTTP3 = '''
func (s *RequestStream) ReserveDatagramBurst() func() {
	return s.str.ReserveDatagramBurst()
}

func (s *Stream) ReserveDatagramBurst() func() {
	t, ok := s.datagramStream.(*stateTrackingStream)
	if !ok || s.conn == nil || s.conn.conn == nil {
		return nil
	}
	release := s.conn.conn.ReserveDatagramBurst()
	if release == nil {
		return nil
	}
	t.mx.Lock()
	t.burstReaders++
	t.mx.Unlock()
	return sync.OnceFunc(func() {
		t.mx.Lock()
		t.burstReaders--
		t.mx.Unlock()
		release()
	})
}
'''


def extend(name, text):
    """Also used on diagnostic copies *after* adding lab-only counters."""
    if name == "connection.go":
        # A stall in handlePackets happens before QUIC DATAGRAM decoding.
        # Reserve a bounded 384 extra slots only for active leases. Both
        # ACK scheduling and packet-processing batch size are unchanged.
        extra, edits = "", [
            ("receivedPacketMx     sync.Mutex", "fcnReaders int\n\treceivedPacketMx     sync.Mutex"),
            ("if c.receivedPackets.Len() >= protocol.MaxConnUnprocessedPackets {",
             "limit := protocol.MaxConnUnprocessedPackets\n\tif c.fcnReaders > 0 {\n"
             "\t\tlimit += 384\n\t}\n\tif c.receivedPackets.Len() >= limit {"),
        ]
    elif name == "datagram_queue.go":
        extra, edits = QUIC, [
            ("rcvMx    sync.Mutex", "burstReaders int\n\trcvMx    sync.Mutex"),
            ("if len(h.rcvQueue) < maxDatagramRcvQueueLen {",
             "limit := maxDatagramRcvQueueLen\n\tif h.burstReaders > 0 {\n"
             "\t\tlimit = 384\n\t}\n\tif len(h.rcvQueue) < limit {"),
            ("h.rcvQueue = h.rcvQueue[1:]", "h.rcvQueue[0] = nil\n\t\t\th.rcvQueue = h.rcvQueue[1:]"),
        ]
    elif name == "http3/state_tracking_stream.go":
        extra, edits = HTTP3, [
            ("mx      sync.Mutex", "burstReaders int\n\tmx      sync.Mutex"),
            ("if len(s.queue) >= streamDatagramQueueLen {",
             "limit := streamDatagramQueueLen\n\tif s.burstReaders > 0 {\n"
             "\t\tlimit = 384\n\t}\n\tif len(s.queue) >= limit {"),
            ("s.queue = s.queue[1:]", "s.queue[0] = nil\n\t\ts.queue = s.queue[1:]"),
        ]
    else:
        raise ValueError("unexpected QUIC source file")
    for old, new in edits:
        if text.count(old) != 1:
            raise ValueError("unexpected receive implementation in " + name)
        text = text.replace(old, new)
    return text + extra


def prepare(root, destination, env):
    subprocess.run(["go", "mod", "download", MODULE], cwd=root, env=env, check=True)
    info = json.loads(subprocess.check_output(
        ["go", "list", "-mod=readonly", "-m", "-json", MODULE], cwd=root, env=env))
    if info.get("Replace") or info.get("Version") != VERSION or not info.get("Dir"):
        raise ValueError("expected the pinned, downloaded, unmodified quic-go dependency")
    source = Path(info["Dir"])
    for name, checksum in PINS.items():
        if sha256((source / name).read_bytes()).hexdigest() != checksum:
            raise ValueError("quic-go source has changed, review " + name)
    copy = shutil.copytree(source, destination)
    # Cache directories are normally read-only. Only touch the private copy.
    for directory, _, _ in os.walk(copy):
        os.chmod(directory, 0o700)
    for name in PINS:
        path = copy / name
        path.chmod(0o600)
        path.write_text(extend(name, path.read_text()), encoding="utf8")
    return copy


def bind(module, dependency):
    return module + "\nreplace " + MODULE + " => " + json.dumps(str(dependency.resolve())) + "\n"


def main(args):
    if not args or args[0] not in ("test", "build") or any(a.startswith(("-mod", "-overlay")) for a in args[1:]):
        raise SystemExit("usage: build_burst.py build|test [Go options and packages]")
    root = Path.cwd()
    env = dict(os.environ, GOWORK="off")
    with TemporaryDirectory(prefix="fcn-burst-") as directory:
        tmp = Path(directory)
        dep = prepare(root, tmp/"quic", env)
        mod = tmp/"burst.mod"
        mod.write_text(bind((root/"go.mod").read_text(), dep), encoding="utf8")
        shutil.copyfile(root/"go.sum", mod.with_suffix(".sum"))
        return subprocess.run(["go", args[0], "-mod=readonly", "-modfile="+str(mod), *args[1:]],
                              cwd=root, env=env).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
