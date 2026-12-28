package fcn

import (
	bbr "github.com/fastcat920/fcn/internal/congestion_v2"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/congestion"
)

// NewQUICBBR returns the same controller as ApplyQUICBBR, before it is
// installed, so that FCN v3.1 can observe its per-packet loss callback.
func NewQUICBBR(q *quic.Conn) congestion.CongestionControlEx {
	return bbr.NewBbrSender(bbr.GetInitialPacketSize(q), 32, "")
}

// NewLongRTTBBR keeps the normal pacing, congestion recovery and maximum
// window. FCN v3.2-C selects it once on stable, high RTT handshakes only.
func NewLongRTTBBR(q *quic.Conn) congestion.CongestionControlEx {
	return bbr.NewBbrSender(bbr.GetInitialPacketSize(q), 64, "")
}

// LongRTTBBR selects a factory before the connection is installed. Both
// profiles use the same initial window and the normal QUIC pacing limits.
func LongRTTBBR(sustained bool) func(*quic.Conn) congestion.CongestionControlEx {
	if !sustained {
		return NewLongRTTBBR
	}
	return func(q *quic.Conn) congestion.CongestionControlEx {
		return bbr.NewBbrSender(bbr.GetInitialPacketSize(q), 64, bbr.ProfileSustained)
	}
}

// ApplyQUICBBR applies the default FCN congestion controller to a QUIC connection.
func ApplyQUICBBR(conn *quic.Conn) {
	setProfileCC(conn, "bbr", "")
}
