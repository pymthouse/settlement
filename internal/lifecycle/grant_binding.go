package lifecycle

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/m4"
	"github.com/pymthouse/settlement/internal/openmeter"
	"github.com/pymthouse/settlement/internal/stripe"
)

// GrantBindLease is how long a crashed holder blocks one invoice's freeze
// and finalization. It outlasts the Stripe calls inside the critical section
// (a 30s timeout, a few retries) and then lets the next driver proceed.
const GrantBindLease = 5 * time.Minute

// GrantBindLock is the lease that lets one driver freeze and finalize an
// invoice. dedupe.Store satisfies it. The claim is held only for that
// critical section.
type GrantBindLock interface {
	// Claim records the key and reports whether this caller set it.
	Claim(ctx context.Context, key string) (bool, error)
	// Release drops the key.
	Release(ctx context.Context, key string) error
}

// MetaM4GrantID names the M4 grant a usage invoice refills.
//
// pymthouse writes it onto the OpenMeter customer when a tenant registers its
// users; that is the customer's current binding. Settlement freezes it onto
// the Stripe invoice while the invoice is still a draft, so a payment always
// refills the grant that was bound when the invoice was raised, and a binding
// that changed in between surfaces as a fault rather than a silent redirect.
//
// The Stripe invoice is the frozen store, not the OpenMeter invoice: OpenMeter
// only edits an invoice through a full-replace PUT of its lines and workflow,
// which settlement has no business round-tripping. The Stripe invoice is
// settlement's own object, already the join between the two systems, and is
// re-read and verified at payment time anyway.
const MetaM4GrantID = "m4_grant_id"

// currentGrant is the customer's grant binding right now; empty when unbound.
//
// It reads the customer past the metadata cache: the answer is frozen onto an
// invoice or compared with a frozen one, so a binding changed a moment ago
// must not lose to a cached copy.
//
// A binding that is not a valid M4 grant id is a permanent fault here, before
// it can be frozen onto an invoice and charged. M4 would refuse the refill
// after the customer had paid.
func (s *Settler) currentGrant(ctx context.Context, inv *openmeter.Invoice) (string, error) {
	metadata, err := s.freshCustomerMetadata(ctx, inv)
	if err != nil {
		return "", err
	}
	grant := strings.TrimSpace(metadata.Get(MetaM4GrantID))
	if grant != "" && !m4.ValidGrantID(grant) {
		return "", faults.Permanentf("invalid_m4_grant",
			"customer %s is bound to %s %q, which is not a valid M4 grant id", inv.Customer.ID, MetaM4GrantID, grant)
	}
	return grant, nil
}

// frozenGrant is the binding recorded on the Stripe invoice; empty when none.
func frozenGrant(stripeInvoice *stripe.Invoice) string {
	return strings.TrimSpace(stripeInvoice.Metadata[MetaM4GrantID])
}

// syncGrantBinding freezes the grant and, when finalize is set, finalizes the
// Stripe invoice, as one critical section.
//
// The lock is per OpenMeter invoice and is shared by live hooks, the
// reconciliation sweep and every replica. The Stripe invoice is re-read after
// the lock is held, so a driver that observed an unstamped draft cannot write
// a grant onto an invoice another driver has already stamped or finalized.
// A busy lock is a retryable error: the caller comes back and re-reads.
func (s *Settler) syncGrantBinding(
	ctx context.Context,
	inv *openmeter.Invoice,
	tgt target,
	stripeInvoice *stripe.Invoice,
	finalize bool,
) (*stripe.Invoice, error) {
	if s.bridge == nil {
		if !finalize {
			return stripeInvoice, nil
		}
		return s.finalizeDraftStripeInvoice(ctx, inv, tgt, stripeInvoice)
	}

	release, err := s.claimGrantBind(ctx, inv.ID)
	if err != nil {
		return nil, err
	}
	defer release()

	fresh, err := s.stripe.GetInvoice(ctx, stripeInvoice.ID, tgt.requestOptions(""))
	if err != nil {
		return nil, classify("stripe_invoice_unreadable",
			fmt.Errorf("re-read stripe invoice %s before freezing its grant: %w", stripeInvoice.ID, err))
	}
	if err := s.freezeGrantBinding(ctx, inv, tgt, fresh); err != nil {
		return nil, err
	}
	if !finalize {
		return fresh, nil
	}
	return s.finalizeDraftStripeInvoice(ctx, inv, tgt, fresh)
}

func (s *Settler) claimGrantBind(ctx context.Context, invoiceID string) (func(), error) {
	if s.grantBind == nil {
		return nil, fmt.Errorf("m4 grant binding lock is not configured for %s", invoiceID)
	}
	key := "m4-grant-bind:" + invoiceID
	claimed, err := s.grantBind.Claim(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("claim m4 grant binding for %s: %w", invoiceID, err)
	}
	if !claimed {
		return nil, fmt.Errorf("m4 grant binding for %s is in progress", invoiceID)
	}
	return func() {
		if err := s.grantBind.Release(context.WithoutCancel(ctx), key); err != nil {
			s.log.Warn("could not release the m4 grant binding", "invoice_id", invoiceID, "error", err)
		}
	}, nil
}

// freezeGrantBinding stamps the customer's current grant onto a draft Stripe
// invoice that does not carry one yet.
//
// It is write-once: an invoice that already froze a grant keeps it even if the
// customer has since been rebound, and a finalized invoice is never stamped.
// Callers hold the grant-bind lock and pass the invoice they re-read while
// holding it. It runs at both the draft and the issuing hook, so a redelivery
// or an invoice drafted before the bridge was enabled is still covered up to
// the moment it is finalized.
func (s *Settler) freezeGrantBinding(ctx context.Context, inv *openmeter.Invoice, tgt target, stripeInvoice *stripe.Invoice) error {
	if s.bridge == nil || stripeInvoice.Status != "draft" || frozenGrant(stripeInvoice) != "" {
		return nil
	}
	grant, err := s.currentGrant(ctx, inv)
	if err != nil || grant == "" {
		return err
	}

	params := url.Values{}
	setStripeMetadata(params, MetaM4GrantID, grant)
	updated, err := s.stripe.UpdateInvoice(ctx, stripeInvoice.ID, params, tgt.requestOptions(""))
	if err != nil {
		return classify("stripe_invoice_rejected",
			fmt.Errorf("freeze m4 grant on stripe invoice %s: %w", stripeInvoice.ID, err))
	}
	*stripeInvoice = *updated

	s.log.Info("froze m4 grant binding",
		"invoice_id", inv.ID, "stripe_invoice", stripeInvoice.ID, "m4_grant_id", grant)
	return nil
}
