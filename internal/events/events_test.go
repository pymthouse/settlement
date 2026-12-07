package events

import (
	"errors"
	"strings"
	"testing"
)

func TestDescribeStripePrefersConnectAccountAsKey(t *testing.T) {
	body := []byte(`{
		"id":"evt_123","type":"invoice.payment_succeeded","account":"acct_dev1","livemode":true,
		"data":{"object":{"id":"in_9","customer":"cus_9"}}
	}`)

	desc, err := DescribeStripe(body)
	if err != nil {
		t.Fatalf("DescribeStripe: %v", err)
	}
	if desc.PartitionKey != "acct_dev1" {
		t.Errorf("PartitionKey = %q, want the Connect account", desc.PartitionKey)
	}
	if desc.EventID != "evt_123" || desc.EventType != "invoice.payment_succeeded" {
		t.Errorf("unexpected descriptor: %+v", desc)
	}
	if !desc.Livemode {
		t.Error("livemode not carried through")
	}
	if desc.DedupeKey() != "stripe:evt_123" {
		t.Errorf("DedupeKey = %q", desc.DedupeKey())
	}
}

func TestDescribeStripeKeyFallbacks(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "falls back to the customer when there is no account",
			body: `{"id":"evt_1","type":"invoice.paid","data":{"object":{"id":"in_1","customer":"cus_7"}}}`,
			want: "cus_7",
		},
		{
			name: "reads an expanded customer object",
			body: `{"id":"evt_1","type":"invoice.paid","data":{"object":{"id":"in_1","customer":{"id":"cus_8"}}}}`,
			want: "cus_8",
		},
		{
			name: "falls back to the object id",
			body: `{"id":"evt_1","type":"customer.created","data":{"object":{"id":"cus_9"}}}`,
			want: "cus_9",
		},
		{
			name: "falls back to the event id",
			body: `{"id":"evt_1","type":"ping","data":{"object":{}}}`,
			want: "evt_1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			desc, err := DescribeStripe([]byte(tc.body))
			if err != nil {
				t.Fatalf("DescribeStripe: %v", err)
			}
			if desc.PartitionKey != tc.want {
				t.Errorf("PartitionKey = %q, want %q", desc.PartitionKey, tc.want)
			}
		})
	}
}

func TestDescribeStripeRejectsUnusableBodies(t *testing.T) {
	for _, body := range []string{`not json`, `{}`, `{"id":"evt_1"}`, `{"type":"invoice.paid"}`} {
		if _, err := DescribeStripe([]byte(body)); !errors.Is(err, ErrUnparseable) {
			t.Errorf("DescribeStripe(%q) error = %v, want ErrUnparseable", body, err)
		}
	}
}

func TestDescribeOpenMeterKeysOnCustomer(t *testing.T) {
	body := []byte(`{
		"id":"01J2KNP","type":"invoice.updated","timestamp":"2026-08-04T12:00:00Z",
		"data":{"id":"inv_1","customer":{"id":"cus_om_1","key":"owner-42"}}
	}`)

	desc, err := DescribeOpenMeter(body)
	if err != nil {
		t.Fatalf("DescribeOpenMeter: %v", err)
	}
	if desc.PartitionKey != "cus_om_1" {
		t.Errorf("PartitionKey = %q, want the OpenMeter customer id", desc.PartitionKey)
	}
	if desc.Source != SourceOpenMeter || desc.EventID != "01J2KNP" {
		t.Errorf("unexpected descriptor: %+v", desc)
	}
}

func TestDescribeOpenMeterKeyFallbacks(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"customer key", `{"id":"n1","type":"invoice.updated","data":{"id":"inv_1","customer":{"key":"owner-42"}}}`, "owner-42"},
		{"invoice id", `{"id":"n1","type":"invoice.updated","data":{"id":"inv_1"}}`, "inv_1"},
		{"event id", `{"id":"n1","type":"entitlements.reset"}`, "n1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			desc, err := DescribeOpenMeter([]byte(tc.body))
			if err != nil {
				t.Fatalf("DescribeOpenMeter: %v", err)
			}
			if desc.PartitionKey != tc.want {
				t.Errorf("PartitionKey = %q, want %q", desc.PartitionKey, tc.want)
			}
		})
	}
}

func TestDescribeCollectRequestKeysOnCustomer(t *testing.T) {
	body := []byte(`{"clientId":"client_1","externalUserId":"eu_1","customerId":"cus_om_1","requestId":"req_1"}`)

	desc, err := DescribeCollectRequest(body)
	if err != nil {
		t.Fatalf("DescribeCollectRequest: %v", err)
	}
	if desc.Source != SourceCollectRequest {
		t.Errorf("Source = %q, want %q", desc.Source, SourceCollectRequest)
	}
	if desc.PartitionKey != "cus_om_1" {
		t.Errorf("PartitionKey = %q, want the OpenMeter customer id, so this lands in the same lane as that customer's other events", desc.PartitionKey)
	}
	if desc.EventID != "req_1" {
		t.Errorf("EventID = %q, want the caller-minted requestId", desc.EventID)
	}
	if desc.EventType != "collect.requested" {
		t.Errorf("EventType = %q, want collect.requested", desc.EventType)
	}
}

func TestDescribeCollectRequestRejectsMissingFields(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing customerId", `{"clientId":"client_1","externalUserId":"eu_1","requestId":"req_1"}`},
		{"missing requestId", `{"clientId":"client_1","externalUserId":"eu_1","customerId":"cus_om_1"}`},
		{"unparseable", `not json`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DescribeCollectRequest([]byte(tc.body)); !errors.Is(err, ErrUnparseable) {
				t.Errorf("err = %v, want ErrUnparseable", err)
			}
		})
	}
}

// A second, genuinely distinct collect request for the same customer must
// not be mistaken for a retry of the first: without a caller-minted
// requestId to key on, a content hash of {clientId, externalUserId,
// customerId} would be identical across both and the second would be
// silently deduped away as a duplicate of the first.
func TestDescribeCollectRequestDistinctRequestsGetDistinctKeys(t *testing.T) {
	first, err := DescribeCollectRequest([]byte(`{"customerId":"cus_om_1","requestId":"req_1"}`))
	if err != nil {
		t.Fatal(err)
	}
	second, err := DescribeCollectRequest([]byte(`{"customerId":"cus_om_1","requestId":"req_2"}`))
	if err != nil {
		t.Fatal(err)
	}
	if first.DedupeKey() == second.DedupeKey() {
		t.Fatalf("two distinct raise requests for the same customer must not collapse to one dedupe key: %q", first.DedupeKey())
	}
	if first.PartitionKey != second.PartitionKey {
		t.Fatalf("both requests are for the same customer and must land in the same lane: %q vs %q", first.PartitionKey, second.PartitionKey)
	}
}

func TestDescribeDispatchesCollectRequest(t *testing.T) {
	desc, err := Describe(SourceCollectRequest, []byte(`{"customerId":"cus_om_1","requestId":"req_1"}`))
	if err != nil {
		t.Fatalf("Describe: %v", err)
	}
	if desc.Source != SourceCollectRequest || desc.PartitionKey != "cus_om_1" {
		t.Errorf("unexpected descriptor: %+v", desc)
	}
}

// Every event for one payer must land on one partition, or the lifecycle can
// be processed out of order.
func TestPartitionKeyIsStableAcrossEventsForOnePayer(t *testing.T) {
	first, err := DescribeOpenMeter([]byte(`{"id":"n1","type":"invoice.created","data":{"id":"inv_1","customer":{"id":"cus_1"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	second, err := DescribeOpenMeter([]byte(`{"id":"n2","type":"invoice.updated","data":{"id":"inv_1","customer":{"id":"cus_1"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if first.PartitionKey != second.PartitionKey {
		t.Fatalf("keys diverged: %q vs %q", first.PartitionKey, second.PartitionKey)
	}
}

func TestDescribeUnknownSource(t *testing.T) {
	if _, err := Describe("paypal", []byte(`{}`)); !errors.Is(err, ErrUnparseable) {
		t.Fatalf("expected ErrUnparseable for an unknown source, got %v", err)
	}
}

func TestIsOpenMeterInvoiceEvent(t *testing.T) {
	yes := []string{"invoice.created", "invoice.updated", "invoicing.invoice.updated"}
	no := []string{"entitlements.reset", "entitlements.balance.threshold", "invoice.deleted", ""}

	for _, eventType := range yes {
		if !IsOpenMeterInvoiceEvent(eventType) {
			t.Errorf("IsOpenMeterInvoiceEvent(%q) = false, want true", eventType)
		}
	}
	for _, eventType := range no {
		if IsOpenMeterInvoiceEvent(eventType) {
			t.Errorf("IsOpenMeterInvoiceEvent(%q) = true, want false", eventType)
		}
	}
}

func TestDescribePymthouseCommandKeysOnTheCommandKey(t *testing.T) {
	desc, err := Describe(SourcePymthouseCommand,
		[]byte(`{"id":"cmd_1","type":"user_balance_move.advance","key":"app_1:user_1","subject":{"appId":"app_1"}}`))
	if err != nil {
		t.Fatalf("Describe: %v", err)
	}
	want := Descriptor{
		Source:       SourcePymthouseCommand,
		EventID:      "cmd_1",
		EventType:    "user_balance_move.advance",
		PartitionKey: "app_1:user_1",
	}
	if desc != want {
		t.Errorf("descriptor = %+v, want %+v", desc, want)
	}
	if desc.DedupeKey() != "pymthouse-command:cmd_1" {
		t.Errorf("dedupe key = %q", desc.DedupeKey())
	}
}

func TestDescribePymthouseCommandRejectsAnIncompleteEnvelope(t *testing.T) {
	long := strings.Repeat("k", maxCommandFieldLen+1)
	for name, body := range map[string]string{
		"not json":     `nope`,
		"missing id":   `{"type":"t","key":"k"}`,
		"missing type": `{"id":"i","key":"k"}`,
		"missing key":  `{"id":"i","type":"t"}`,
		"long key":     `{"id":"i","type":"t","key":"` + long + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := DescribePymthouseCommand([]byte(body)); !errors.Is(err, ErrUnparseable) {
				t.Errorf("err = %v, want ErrUnparseable", err)
			}
		})
	}
}
