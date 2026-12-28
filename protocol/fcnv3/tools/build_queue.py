#!/usr/bin/env python3
"""Build L with K's receive handoff and local loss attribution.

Only touch a private copy of the pinned dependency. Observe the header of a
lost CONNECT-UDP DATAGRAM before QUIC releases its frames. Do not requeue it,
alter the loss decision or change the congestion callback.
"""
from hashlib import sha256
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

import build_burst as burst
import build_ramp as ramp

HANDLER = "internal/ackhandler/sent_packet_handler.go"
HANDLER_SHA = "39269ba19dd78e28ee0107d9994be3419558269f3fc0f35f2742c1c6a3756d57"
MARKER = """
// ReportsDatagramLossHeaders identifies the opt-in FCN build.
func (*Conn) ReportsDatagramLossHeaders() {}
"""
HOOK = """if a, ok := cc.(*ccAdapterEx); ok && encLevel == protocol.Encryption1RTT && !p.IsPathMTUProbePacket {
                    if observer, ok := a.CC.(interface{ OnFCNGroupLoss(uint64, byte, uint32) }); ok {
                        for _, frame := range p.Frames {
                            d, ok := frame.Frame.(*wire.DatagramFrame)
                            if !ok { continue }
                            stream, n, err := quicvarint.Parse(d.Data)
                            if err == nil && len(d.Data) >= n+6 && d.Data[n] == 2 {
                                observer.OnFCNGroupLoss(stream, d.Data[n+1], binary.BigEndian.Uint32(d.Data[n+2:n+6]))
                            }
                        }
                    }
                }
                """


def patch(text):
    if sha256(text.encode()).hexdigest() != HANDLER_SHA:
        raise ValueError("review the pinned QUIC loss path before enabling L")
    text = ramp.once(text, 'import (\n', 'import (\n\t"encoding/binary"\n')
    text = ramp.once(text, '\t"github.com/metacubex/quic-go/qlog"',
                     '\t"github.com/metacubex/quic-go/quicvarint"\n\t"github.com/metacubex/quic-go/qlog"')
    before = 'h.removeFromBytesInFlight(p)\n\t\t\t\t'
    call = 'h.queueFramesForRetransmission(p)'
    return ramp.once(text, before + call, before + HOOK + call)


def prepare(root, destination, env):
    dep = ramp.prepare(root, destination, env)
    target = dep / HANDLER
    modified = patch(target.read_text(encoding="utf8"))
    target.chmod(0o600)
    target.write_text(modified, encoding="utf8")
    conn = dep / "connection.go"
    conn.write_text(conn.read_text(encoding="utf8") + MARKER, encoding="utf8")
    return dep


def main(args):
    if not args or args[0] not in ("test", "build") or any(a.startswith(("-mod", "-overlay")) for a in args[1:]):
        raise SystemExit("usage: build_queue.py build|test [Go options and packages]")
    root = Path.cwd()
    env = dict(os.environ, GOWORK="off")
    with TemporaryDirectory(prefix="fcn-queue-") as directory:
        tmp = Path(directory)
        dep = prepare(root, tmp/"quic", env)
        mod = tmp/"queue.mod"
        mod.write_text(burst.bind((root/"go.mod").read_text(), dep), encoding="utf8")
        shutil.copyfile(root/"go.sum", mod.with_suffix(".sum"))
        return subprocess.run(["go", args[0], "-mod=readonly", "-modfile="+str(mod), *args[1:]],
                              cwd=root, env=env).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
