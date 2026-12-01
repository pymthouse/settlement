package lifecycle

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/m4"
	"github.com/pymthouse/settlement/internal/openmeter"
	"github.com/pymthouse/settlement/internal/stripe"
)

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

// freezeGrantBinding stamps the customer's current grant onto a draft Stripe
// invoice that does not carry one yet.
//
// It is write-once: an invoice that already froze a grant keeps it even if the
// customer has since been rebound, and a finalized invoice is never stamped.
// It runs at both the draft and the issuing hook, so a redelivery or an
// invoice drafted before the bridge was enabled is still covered up to the
// moment it is finalized.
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
