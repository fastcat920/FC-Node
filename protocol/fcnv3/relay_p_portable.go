//go:build !linux || android

package fcnv3

import (
	"io"
	"net"
)

func tuneBatchSocket(*net.UDPConn)                          {}
func newBatchSocket(u *net.UDPConn) (io.Reader, packetSink) { return u, plainSink{u} }
