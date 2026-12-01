package lifecycle

import (
	"context"

	"github.com/pymthouse/settlement/internal/faults"
)

// RefillMarks remembers paid invoices whose grant refill reached a final
// outcome, so the reconciliation sweep stops replaying them.
//
// A final outcome is a refill M4 acknowledged, a refill that correctly moves
// nothing (zero amount, unbound customer, no grant frozen), or a permanent
// fault. Only a transient failure leaves an invoice unmarked, and that is
// what the sweep exists to retry. dedupe.Store satisfies this with a TTL that
// covers SETTLEMENT_M4_REFILL_LOOKBACK.
//
// Marks gate only the sweep. A live event or a DLQ redrive always runs the
// refill, so an operator who fixes a permanent fault recovers it the usual way.
type RefillMarks interface {
	// Claim records the key and reports whether this caller set it.
	Claim(ctx context.Context, key string) (bool, error)
	// Release drops the key.
	Release(ctx context.Context, key string) error
}

func refillMarkKey(invoiceID string) string { return "m4-refill:" + invoiceID }

// refillFinal reports whether a refill result is a final outcome.
func refillFinal(err error) bool { return err == nil || faults.IsPermanent(err) }

// markRefill records a final refill outcome. It is best-effort: a lost mark
// costs one more idempotent replay.
func (s *Settler) markRefill(ctx context.Context, invoiceID string, err error) {
	if s.refillMarks == nil || !refillFinal(err) {
		return
	}
	if _, markErr := s.refillMarks.Claim(ctx, refillMarkKey(invoiceID)); markErr != nil {
		s.log.Warn("could not mark the m4 refill final", "invoice_id", invoiceID, "error", markErr)
	}
}

// ClaimRefillReplay claims a paid invoice for a sweep replay of its grant
// refill, before the sweep spends any reads on it.
//
// ok is false when the invoice's refill already reached a final outcome or
// another worker is replaying it. Otherwise the caller must call finish with
// the replay's error: finish keeps the mark for a final outcome and drops it
// for a transient one, so the next sweep retries it.
//
// When the marks store fails, the replay goes ahead unmarked. Replays are
// idempotent in M4, and skipping them would stall recovery.
func (s *Settler) ClaimRefillReplay(ctx context.Context, invoiceID string) (finish func(error), ok bool) {
	noop := func(error) {
		// No mark was claimed, so a later finish has nothing to release.
	}
	if s.refillMarks == nil {
		return noop, true
	}
	key := refillMarkKey(invoiceID)
	claimed, err := s.refillMarks.Claim(ctx, key)
	if err != nil {
		s.log.Warn("could not claim the m4 refill replay; replaying unmarked", "invoice_id", invoiceID, "error", err)
		return noop, true
	}
	if !claimed {
		return noop, false
	}
	return func(replayErr error) {
		if refillFinal(replayErr) {
			return
		}
		if err := s.refillMarks.Release(ctx, key); err != nil {
			s.log.Warn("could not release the m4 refill replay", "invoice_id", invoiceID, "error", err)
		}
	}, true
}
