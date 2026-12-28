package fcnv3

import "github.com/metacubex/quic-go"

// SupportsV4 reports the optional queue and loss tracking build, not account access.
func SupportsV4() bool {
	_, ok := any((*quic.Conn)(nil)).(interface{ ReportsDatagramLossHeaders() })
	return ok
}
