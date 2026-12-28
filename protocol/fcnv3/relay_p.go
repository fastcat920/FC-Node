package fcnv3

import (
	"context"
	"errors"
	"io"
	"net"
)

const relayBatchSize = 8

// Drain only immediately available data after the normal burst reservation.
// Never race burstReader's fallback worker and never wait to fill a batch.
type readyFrames interface{ DrainFCN([][]byte) int }
type packetSink interface{ WriteFCNBatch([][]byte) error }
type frameBatch struct {
	frames [relayBatchSize][]byte
	pos, n int
}

var batchDone = errors.New("FCN batch drained")

func (b *frameBatch) ReceiveDatagram(context.Context) ([]byte, error) {
	if b.pos == b.n {
		return nil, batchDone
	}
	data := b.frames[b.pos]
	b.frames[b.pos] = nil
	b.pos++
	return data, nil
}

func (f *datagramFEC) forwardBatches(ctx context.Context, source *burstReader, drain readyFrames, sink packetSink, touch func(), oversize func()) {
	var b frameBatch
	var packets [relayBatchSize][]byte
	for ctx.Err() == nil {
		var input datagramReceiver = source
		if b.pos < b.n {
			input = &b
		}
		n := 0
		for n < len(packets) {
			payload, err := f.receive(ctx, input, oversize)
			if err == batchDone {
				if n == 0 {
					input = source
					continue
				}
				break
			}
			if err != nil || ctx.Err() != nil {
				return
			}
			packets[n] = payload
			n++
			if !source.expanded {
				break
			}
			if input != &b {
				b.pos = 0
				b.n = drain.DrainFCN(b.frames[:len(packets)-1])
				input = &b
			}
		}
		if ctx.Err() != nil || sink.WriteFCNBatch(packets[:n]) != nil {
			return
		}
		clear(packets[:n])
		touch()
	}
}

// Limit the number of associations holding extra socket memory.
var batchSlots = make(chan struct{}, 32)

func (f *datagramFEC) batchUpstream(c net.Conn) (io.Reader, packetSink, func()) {
	if f != nil && f.drainRelay && !f.batchRelay {
		return c, plainSink{c}, nil
	}
	if f != nil && f.batchRelay {
		if sink, ok := c.(packetSink); ok {
			return c, sink, nil
		}
		if u, ok := c.(*net.UDPConn); ok && u.RemoteAddr() != nil {
			select {
			case batchSlots <- struct{}{}:
				// Advisory only; actual limits are controlled by the OS.
				tuneBatchSocket(u)
				r, w := newBatchSocket(u)
				return r, w, func() { <-batchSlots }
			default:
			}
		}
	}
	return c, nil, nil
}

type plainSink struct{ c net.Conn }

func (w plainSink) WriteFCNBatch(list [][]byte) error {
	for _, p := range list {
		n, err := w.c.Write(p)
		if err != nil {
			return err
		}
		if n != len(p) {
			return io.ErrShortWrite
		}
	}
	return nil
}
