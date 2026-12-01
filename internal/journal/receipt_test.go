package journal

import (
	"path/filepath"
	"testing"
	"time"

	"leasecanvas/internal/renew"
)

func receiptEvent(seqTime time.Time) Event {
	r := renew.RenewalReceipt{
		Identity:      "4:a:eth0",
		TransactionID: 55,
		Intent:        renew.Renew,
		Fingerprint:   "abc123",
		LeaseID:       "lease-9",
		Generation:    2,
		PoolID:        "p",
		Resource:      "10.0.0.9",
		ServerID:      "s",
		AcquiredAt:    seqTime,
		T1At:          seqTime.Add(30 * time.Second),
		T2At:          seqTime.Add(50 * time.Second),
		ExpiresAt:     seqTime.Add(60 * time.Second),
		CreatedAt:     seqTime,
	}
	return Event{Kind: RenewalReceipt, At: seqTime, Receipt: &r}
}

func TestRenewalReceiptEventRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipts.lcj")
	log, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	lease := event(time.Unix(100, 0).UTC())
	if err := log.Append(lease); err != nil {
		t.Fatal(err)
	}
	if err := log.Append(receiptEvent(time.Unix(101, 0).UTC())); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	scan, err := Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Events) != 2 {
		t.Fatalf("events=%d", len(scan.Events))
	}
	got := scan.Events[1]
	if got.Kind != RenewalReceipt || got.Receipt == nil {
		t.Fatalf("event=%#v", got)
	}
	if got.Receipt.TransactionID != 55 || got.Receipt.Resource != "10.0.0.9" || got.Sequence != 2 {
		t.Fatalf("receipt=%#v", got.Receipt)
	}
	if !got.Receipt.ExpiresAt.Equal(time.Unix(101, 0).UTC().Add(60 * time.Second)) {
		t.Fatalf("absolute expiry not preserved: %s", got.Receipt.ExpiresAt)
	}
}

func TestRenewalReceiptEventRequiresReceipt(t *testing.T) {
	l, _, _ := Open(filepath.Join(t.TempDir(), "x.lcj"))
	defer l.Close()
	if err := l.Append(Event{Kind: RenewalReceipt, At: time.Unix(1, 0).UTC()}); err == nil {
		t.Fatal("expected validation failure for receipt event without payload")
	}
}
