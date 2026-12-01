package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/pymthouse/settlement/internal/config"
	"github.com/pymthouse/settlement/internal/lifecycle"
	"github.com/pymthouse/settlement/internal/metrics"
	"github.com/pymthouse/settlement/internal/openmeter"
)

// Reconciler re-drives invoices that stopped moving.
//
// Every event-driven pipeline eventually drops something: a notification
// channel is misconfigured for an afternoon, a webhook endpoint 500s past its
// retry budget, a topic is recreated. Without a sweep those invoices sit at a
// pause point indefinitely and nobody finds out until a customer asks why they
// were never billed. The sweep asks OpenMeter directly which invoices are
// still waiting, and pushes them through the same handlers a live event would
// have used.
type Reconciler struct {
	cfg     config.Worker
	log     *slog.Logger
	om      *openmeter.Client
	settler *lifecycle.Settler
	now     func() time.Time
}

// NewReconciler builds the sweeper.
func NewReconciler(cfg config.Worker, log *slog.Logger, om *openmeter.Client, settler *lifecycle.Settler) *Reconciler {
	return &Reconciler{
		cfg:     cfg,
		log:     log,
		om:      om,
		settler: settler,
		now:     func() time.Time { return time.Now().UTC() },
	}
}

// Run sweeps on an interval until ctx is cancelled.
func (r *Reconciler) Run(ctx context.Context) {
	if r.cfg.ReconcileInterval <= 0 {
		r.log.Info("reconciliation sweep disabled")
		return
	}

	ticker := time.NewTicker(r.cfg.ReconcileInterval)
	defer ticker.Stop()

	r.log.Info("reconciliation sweep enabled",
		"interval", r.cfg.ReconcileInterval.String(), "min_age", r.cfg.ReconcileMinAge.String())

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.Sweep(ctx); err != nil {
				metrics.ReconcileSweeps.WithLabelValues("error").Inc()
				r.log.Error("reconciliation sweep failed", "error", err)
				continue
			}
			metrics.ReconcileSweeps.WithLabelValues("ok").Inc()
		}
	}
}

// Sweep runs one pass over the invoices parked at a sync hook and, when the
// M4 bridge is on, replays grant refills for recently paid invoices.
func (r *Reconciler) Sweep(ctx context.Context) error {
	stuck, err := r.redrive(ctx, openmeter.ListInvoicesInput{
		Statuses: []string{
			openmeter.StatusDraft,
			openmeter.StatusIssuing,
			openmeter.StatusPaymentProcessing,
		},
	}, time.Time{}, nil)
	if err != nil {
		return err
	}

	var refills sweepCounts
	if bridge := r.cfg.PaymentBridge; bridge != nil {
		// A refill that failed past the live retry budget leaves the invoice
		// paid in OpenMeter, so it is never parked at a hook again. Replay the
		// paid invoices updated inside the lookback whose refill has not
		// reached a final outcome: M4 answers a repeated operation ref from
		// its ledger, so a replay is safe, and the refill marks keep a settled
		// invoice from costing reads on every sweep. Newest first, so the pass
		// stops at the window edge.
		refills, err = r.redrive(ctx, openmeter.ListInvoicesInput{
			Statuses: []string{openmeter.StatusPaid},
			OrderBy:  "updatedAt",
			Order:    "DESC",
		}, r.now().Add(-bridge.RefillLookback), r.settler.ClaimRefillReplay)
		if err != nil {
			return err
		}
	}

	r.log.Info("reconciliation sweep complete",
		"redriven", stuck.redriven, "refills_replayed", refills.replayed, "refills_settled", refills.settled)
	return nil
}

// sweepCounts is what one redrive pass did.
type sweepCounts struct {
	// redriven counts stuck invoices moved, replayed grant refills replayed,
	// and settled paid invoices skipped because their refill was final.
	redriven, replayed, settled int
}

// claimReplay claims an invoice before a pass spends reads on it; see
// lifecycle.Settler.ClaimRefillReplay.
type claimReplay func(ctx context.Context, invoiceID string) (finish func(error), ok bool)

// redrive pages through the invoices matching in and drives each one that
// has been still for at least ReconcileMinAge. A non-zero updatedSince ends
// the pass at the first invoice last updated before it, which requires in to
// be ordered by updatedAt descending. A non-nil claim is asked first, and an
// invoice it declines is skipped without being loaded.
//
// It reports stuck invoices it moved and grant refills it replayed apart: a
// replay is the sweep's routine job, not a sign the live pipeline dropped an
// event, so it stays out of settlement_reconcile_redriven_total.
func (r *Reconciler) redrive(ctx context.Context, in openmeter.ListInvoicesInput, updatedSince time.Time, claim claimReplay) (counts sweepCounts, err error) {
	in.PageSize = r.cfg.ReconcilePageSize

	for in.Page = 1; ; in.Page++ {
		list, err := r.om.ListInvoices(ctx, in)
		if err != nil {
			return counts, err
		}
		if len(list.Items) == 0 {
			return counts, nil
		}
		if r.advanceListed(ctx, list.Items, updatedSince, claim, &counts) {
			return counts, nil
		}
		if len(list.Items) < r.cfg.ReconcilePageSize {
			return counts, nil
		}
		if err := ctx.Err(); err != nil {
			return counts, err
		}
	}
}

// advanceListed drives one page. stop is set at the lookback edge, where
// later pages are older still and this pass is finished.
func (r *Reconciler) advanceListed(
	ctx context.Context,
	items []openmeter.Invoice,
	updatedSince time.Time,
	claim claimReplay,
	counts *sweepCounts,
) bool {
	for i := range items {
		invoice := &items[i]
		if !updatedSince.IsZero() && invoice.UpdatedAt.Before(updatedSince) {
			return true
		}
		// Skip anything recent enough that its event may still be in
		// flight. Racing a live notification would mean two workers
		// driving the same invoice at once.
		if r.now().Sub(invoice.UpdatedAt) < r.cfg.ReconcileMinAge {
			continue
		}
		r.advanceOne(ctx, invoice, claim, counts)
	}
	return false
}

// advanceOne drives a single invoice. A failure is logged and swallowed so
// one stuck invoice cannot stop the sweep from rescuing the rest.
func (r *Reconciler) advanceOne(ctx context.Context, invoice *openmeter.Invoice, claim claimReplay, counts *sweepCounts) {
	finish, ok := claimOrKeep(ctx, claim, invoice.ID)
	if !ok {
		counts.settled++
		return
	}

	// List responses are not guaranteed to carry the lines, totals,
	// external ids and metadata draftSync/DriveInvoice need — re-fetch
	// the full invoice before driving it.
	full, err := r.om.GetInvoice(ctx, invoice.ID)
	if err != nil {
		finish(err)
		r.log.Error("reconcile could not reload invoice",
			"invoice_id", invoice.ID, "error", err)
		return
	}

	handler, err := r.settler.DriveInvoice(ctx, full)
	finish(err)
	if err != nil {
		r.log.Error("reconcile could not advance invoice",
			"invoice_id", full.ID,
			"status", full.Status,
			"extended_status", full.StatusDetails.ExtendedStatus,
			"handler", handler,
			"error", err)
		return
	}
	r.countAdvanced(counts, handler, full)
}

// claimOrKeep asks the sweep's claim, if it has one. Without a claim there
// is nothing to release when the drive finishes.
func claimOrKeep(ctx context.Context, claim claimReplay, invoiceID string) (func(error), bool) {
	if claim == nil {
		return func(error) {
			// No refill mark was claimed for this invoice.
		}, true
	}
	return claim(ctx, invoiceID)
}

func (r *Reconciler) countAdvanced(counts *sweepCounts, handler string, full *openmeter.Invoice) {
	switch handler {
	case lifecycle.HandlerNoop:
		return
	case lifecycle.HandlerGrantRefill:
		counts.replayed++
		return
	}
	counts.redriven++
	metrics.ReconcileRedriven.WithLabelValues(handler).Inc()
	r.log.Info("reconcile re-drove stuck invoice",
		"invoice_id", full.ID,
		"handler", handler,
		"status", full.Status,
		"extended_status", full.StatusDetails.ExtendedStatus,
		"stalled_for", r.now().Sub(full.UpdatedAt).Round(time.Second).String())
}
