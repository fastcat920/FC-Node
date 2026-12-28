#!/usr/bin/env python3
"""Build K's optional receive-side handoff on top of the pinned burst build.

Always patch a private dependency copy. A normal reservation, or even a K
build connected to a J peer, retains the old packet scheduling behaviour.
"""
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

import build_burst as burst


def once(text, old, new):
    if text.count(old) != 1:
        raise ValueError("Review the quic-go receive loop before enabling K")
    return text.replace(old, new)


def extend(name, text):
    if name == "connection.go":
        text = once(text, '\t"reflect"', '\t"reflect"\n\t"runtime"')
        text = once(text, "fcnReaders int", "fcnReaders, fcnHandoffs int")
        text = once(text, "c.receivedPackets.PushBack(p)", """c.receivedPackets.PushBack(p)
	// Only check every 64 packets beyond the ordinary 256-packet queue.
	// No change to capacity, receive ordering or the full-queue policy.
	n := c.receivedPackets.Len()
	yield := c.fcnHandoffs > 0 && n >= protocol.MaxConnUnprocessedPackets && n%64 == 0""")
        text = once(text, "case c.notifyReceivedPacket <- struct{}{}:\n\tdefault:\n\t}\n}", """case c.notifyReceivedPacket <- struct{}{}:
	default:
	}
	// Never yield with a receive lock held. Notify the consumer first.
	if yield {
		runtime.Gosched()
	}
}""")
        return text + """
// RequestDatagramHandoff is scoped to a K receive reservation.
func (c *Conn) RequestDatagramHandoff() func() {
	c.receivedPacketMx.Lock()
	c.fcnHandoffs++
	c.receivedPacketMx.Unlock()
	return sync.OnceFunc(func() {
		c.receivedPacketMx.Lock()
		c.fcnHandoffs--
		c.receivedPacketMx.Unlock()
	})
}
"""
    if name == "http3/state_tracking_stream.go":
        return text + """
// Only the request side exposes the new scheduling option.
func (s *RequestStream) ReservePacedDatagramBurst() func() {
	release := s.ReserveDatagramBurst()
	if release == nil {
		return nil
	}
	stop := s.str.conn.conn.RequestDatagramHandoff()
	return sync.OnceFunc(func() {
		stop()
		release()
	})
}
"""
    if name != "datagram_queue.go":
        raise ValueError("unknown receive file")
    return text


def prepare(root, destination, env):
    copy = burst.prepare(root, destination, env)
    for name in burst.PINS:
        path = copy / name
        path.write_text(extend(name, path.read_text()), encoding="utf8")
    return copy


def main(args):
    if not args or args[0] not in ("test", "build") or any(a.startswith(("-mod", "-overlay")) for a in args[1:]):
        raise SystemExit("usage: build_ramp.py build|test [Go options and packages]")
    root = Path.cwd()
    env = dict(os.environ, GOWORK="off")
    with TemporaryDirectory(prefix="fcn-ramp-") as directory:
        tmp = Path(directory)
        dep = prepare(root, tmp/"quic", env)
        mod = tmp/"ramp.mod"
        mod.write_text(burst.bind((root/"go.mod").read_text(), dep), encoding="utf8")
        shutil.copyfile(root/"go.sum", mod.with_suffix(".sum"))
        return subprocess.run(["go", args[0], "-mod=readonly", "-modfile="+str(mod), *args[1:]],
                              cwd=root, env=env).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
