package fcnv3

import (
	"context"
	"time"
)

// HTTP/3 queues just 32 datagrams per request. On a busy association a
// short pause in decoding, the UDP writer or the caller can fill it. Give
// a busy receiver more headroom only once sustained demand is visible.
// Decoding and delivery still have a single owner, including pending repairs.
const (
	burstTrain = 24
	burstSpan  = 8 * time.Millisecond
	burstDepth = 128
	// J may receive the first replies over a paced flight, before the
	// regular 8 ms detector sees a train. Only the first 24 packets count.
	replyLaunchSpan = 48 * time.Millisecond
)

type burstReserver interface{ ReserveDatagramBurst() func() }

// Per process, not per account. A busy peer can't allocate a buffer for
// every allowed UDP target. No up-front reservation for sparse flows.
var burstSlots = make(chan struct{}, 32)

type burstReader struct {
	life    context.Context
	source  datagramReceiver
	metrics *fecCounters

	// Only the consumer touches the detector. Once active, the worker owns
	// source and publishes err via close(packets), after any queued packets.
	first       time.Time
	seen        int
	launchFirst time.Time
	launchLeft  int
	paced       bool
	expanded    bool
	packets     chan []byte
	err         error
}

func (f *datagramFEC) burstReader(life context.Context, src datagramReceiver) *burstReader {
	if f == nil || !f.bufferBursts {
		return nil
	}
	return &burstReader{life: life, source: src, metrics: f.metrics}
}

// The initiator alone can reserve direct receive capacity slightly
// earlier. Absorbing a longer pause on the relay can turn an incoming
// burst into already stale replies. No extra reader or slot is allowed.
func (f *datagramFEC) replyBurstReader(life context.Context, src datagramReceiver) *burstReader {
	r := f.burstReader(life, src)
	if r != nil && f.train != nil {
		if _, ok := src.(burstReserver); ok {
			r.launchLeft = burstTrain
			r.paced = f.drain != nil || f.handoff // K or L initiator only
		}
	}
	return r
}

func (r *burstReader) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.life.Err(); err != nil {
		return nil, err
	}
	if r.packets == nil {
		wire, err := r.source.ReceiveDatagram(ctx)
		if !r.expanded && err == nil && len(wire) >= fecMinSize && len(wire) <= MaxUDPPayload+fecRepairHeader {
			r.observe(time.Now(), burstSlots)
		}
		return wire, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.life.Done():
		return nil, r.life.Err()
	case wire, ok := <-r.packets:
		if !ok {
			return nil, r.err
		}
		return wire, nil
	}
}

func (r *burstReader) observe(now time.Time, slots chan struct{}) {
	launch := false
	if r.launchLeft != 0 {
		if r.launchLeft == burstTrain {
			r.launchFirst = now
		}
		r.launchLeft--
		launch = r.launchLeft == 0 && now.Sub(r.launchFirst) <= replyLaunchSpan
	}
	if r.seen == 0 || now.Sub(r.first) > burstSpan {
		r.first = now
		r.seen = 0
	}
	r.seen++
	dense := r.seen == burstTrain
	if dense {
		r.seen = 0
	} else if !launch {
		return
	}
	select {
	case slots <- struct{}{}:
		// The opt-in QUIC build can absorb a burst *before* either
		// transport queue drops it. Don't stack an extra worker on top.
		if src, ok := r.source.(burstReserver); ok {
			reserve := src.ReserveDatagramBurst
			paced, supportsHandoff := src.(interface{ ReservePacedDatagramBurst() func() })
			if r.paced && supportsHandoff {
				reserve = paced.ReservePacedDatagramBurst
			}
			if release := reserve(); release != nil {
				r.expanded = true
				r.metrics.burstReservations.Add(1)
				if r.paced && supportsHandoff {
					r.metrics.receiveHandoffs.Add(1)
				}
				context.AfterFunc(r.life, func() {
					release()
					<-slots
				})
				return
			}
		}
		if !dense {
			<-slots
			return
		}
		r.packets = make(chan []byte, burstDepth)
		r.metrics.burstReaders.Add(1)
		go r.run(slots)
	default:
		// Stay inline when all reader permits are in use.
	}
}

// HTTP/3 hands us owned wire slices. No payload copies, timers, retry or
// unbounded backlog. A blocked handoff ends with the association, never
// with an individual ReceiveDatagram deadline.
func (r *burstReader) run(slots chan struct{}) {
	defer func() { <-slots; close(r.packets) }()
	for r.life.Err() == nil {
		wire, err := r.source.ReceiveDatagram(r.life)
		if err != nil {
			r.err = err
			return
		}
		select {
		case r.packets <- wire:
			continue
		default:
			r.metrics.burstWaits.Add(1)
		}
		select {
		case r.packets <- wire:
		case <-r.life.Done():
			r.err = r.life.Err()
			return
		}
	}
	r.err = r.life.Err()
}
