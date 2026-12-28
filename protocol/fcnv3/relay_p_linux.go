//go:build linux && !android

package fcnv3

import (
	"golang.org/x/net/ipv4"
	"golang.org/x/sys/unix"
	"io"
	"net"
)

func tuneBatchSocket(u *net.UDPConn) {
	raw, err := u.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		for _, opt := range []int{unix.SO_RCVBUF, unix.SO_SNDBUF} {
			// Linux reports twice the requested size.
			if n, e := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt); e == nil && n < 1<<20 {
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt, 512<<10)
			}
		}
	})
}

type batchSocket struct {
	pc      *ipv4.PacketConn
	in, out [relayBatchSize]ipv4.Message
	storage [relayBatchSize][MaxUDPPayload + 1]byte
	pos, n  int
}

func newBatchSocket(u *net.UDPConn) (io.Reader, packetSink) {
	b := &batchSocket{pc: ipv4.NewPacketConn(u)}
	for i := range b.in {
		b.in[i].Buffers = [][]byte{b.storage[i][:]}
		b.out[i].Buffers = make([][]byte, 1)
	}
	return b, b
}
func (b *batchSocket) Read(p []byte) (int, error) {
	if b.pos == b.n {
		n, err := b.pc.ReadBatch(b.in[:], 0)
		if err != nil {
			return 0, err
		}
		if n <= 0 {
			return 0, io.ErrNoProgress
		}
		b.pos, b.n = 0, n
	}
	i := b.pos
	b.pos++
	return copy(p, b.storage[i][:min(b.in[i].N, len(b.storage[i]))]), nil
}
func (b *batchSocket) WriteFCNBatch(list [][]byte) error {
	msgs := b.out[:len(list)]
	for i, p := range list {
		msgs[i].Buffers[0] = p
	}
	defer func() {
		for i := range list {
			b.out[i].Buffers[0] = nil
		}
	}()
	for len(msgs) > 0 {
		n, err := b.pc.WriteBatch(msgs, 0)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrNoProgress
		}
		msgs = msgs[n:]
	}
	return nil
}
