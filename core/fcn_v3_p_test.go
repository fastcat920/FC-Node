package core

import (
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/pipe"
	"testing"
)

func TestFCNBatchBoundaries(t *testing.T) {
	r, w := pipe.New()
	c := &fcnV3DispatchConn{udp: true, uplink: w}
	if err := c.WriteFCNBatch([][]byte{[]byte("invalid"), make([]byte, 65536)}); err == nil {
		t.Fatal("oversize accepted")
	}
	if err := c.WriteFCNBatch([][]byte{[]byte("one"), []byte("two")}); err != nil {
		t.Fatal(err)
	}
	mb, err := r.ReadMultiBuffer()
	if err != nil {
		t.Fatal(err)
	}
	defer buf.ReleaseMulti(mb)
	if len(mb) != 2 || string(mb[0].Bytes()) != "one" || string(mb[1].Bytes()) != "two" {
		t.Fatal("datagram boundaries or order changed")
	}
}
