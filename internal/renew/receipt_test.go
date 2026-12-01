package renew

import (
	"testing"
	"time"
)

func validReceipt(at time.Time) RenewalReceipt {
	return RenewalReceipt{
		Identity:      "4:a:eth0",
		TransactionID: 7,
		Intent:        Renew,
		Fingerprint:   "deadbeef",
		LeaseID:       "lease-1",
		Generation:    3,
		PoolID:        "p",
		Resource:      "10.0.0.1",
		ServerID:      "s",
		AcquiredAt:    at,
		T1At:          at.Add(30 * time.Second),
		T2At:          at.Add(50 * time.Second),
		ExpiresAt:     at.Add(60 * time.Second),
		CreatedAt:     at,
	}
}

func TestReceiptRecordLookupAndCaseInsensitiveKey(t *testing.T) {
	book := NewReceiptBook()
	at := time.Unix(1000, 0).UTC()
	if err := book.Record(validReceipt(at)); err != nil {
		t.Fatal(err)
	}
	got, ok := book.Lookup("4:A:ETH0", 7)
	if !ok || got.LeaseID != "lease-1" {
		t.Fatalf("got=%#v ok=%t", got, ok)
	}
	if _, ok := book.Lookup("4:a:eth0", 8); ok {
		t.Fatal("unexpected receipt for another transaction")
	}
	if book.Len() != 1 {
		t.Fatalf("len=%d", book.Len())
	}
	next, ok := book.NextExpiry()
	if !ok || !next.Equal(at.Add(60*time.Second)) {
		t.Fatalf("next expiry=%v ok=%t", next, ok)
	}
}

func TestReceiptRejectsIncompleteRecords(t *testing.T) {
	book := NewReceiptBook()
	at := time.Unix(1000, 0).UTC()
	cases := map[string]func(r *RenewalReceipt){
		"missing identity":    func(r *RenewalReceipt) { r.Identity = "" },
		"missing fingerprint": func(r *RenewalReceipt) { r.Fingerprint = "" },
		"unknown intent":      func(r *RenewalReceipt) { r.Intent = "borrow" },
		"missing lease":       func(r *RenewalReceipt) { r.LeaseID = "" },
		"broken timing":       func(r *RenewalReceipt) { r.T1At = r.ExpiresAt.Add(time.Second) },
	}
	for name, mutate := range cases {
		r := validReceipt(at)
		mutate(&r)
		if err := book.Record(r); err == nil {
			t.Fatalf("case %s accepted", name)
		}
	}
}

func TestReceiptRecordSupersedesSameKey(t *testing.T) {
	book := NewReceiptBook()
	at := time.Unix(1000, 0).UTC()
	first := validReceipt(at)
	if err := book.Record(first); err != nil {
		t.Fatal(err)
	}
	second := first
	second.LeaseID = "lease-2"
	second.ExpiresAt = at.Add(90 * time.Second)
	second.T2At = at.Add(80 * time.Second)
	if err := book.Record(second); err != nil {
		t.Fatal(err)
	}
	if book.Len() != 1 {
		t.Fatalf("len=%d", book.Len())
	}
	got, _ := book.Lookup(first.Identity, first.TransactionID)
	if got.LeaseID != "lease-2" {
		t.Fatalf("got=%#v", got)
	}
}

func TestReceiptPruneExpired(t *testing.T) {
	book := NewReceiptBook()
	at := time.Unix(1000, 0).UTC()
	if err := book.Record(validReceipt(at)); err != nil {
		t.Fatal(err)
	}
	if removed := book.PruneExpired(at.Add(59 * time.Second)); removed != 0 {
		t.Fatalf("removed=%d before expiry", removed)
	}
	if removed := book.PruneExpired(at.Add(60 * time.Second)); removed != 1 {
		t.Fatalf("removed=%d at expiry", removed)
	}
	if book.Len() != 0 {
		t.Fatalf("len=%d", book.Len())
	}
	if _, ok := book.NextExpiry(); ok {
		t.Fatal("earliest expiry not reset")
	}
}

func TestReceiptDropIdentity(t *testing.T) {
	book := NewReceiptBook()
	at := time.Unix(1000, 0).UTC()
	a := validReceipt(at)
	b := validReceipt(at)
	b.Identity = "4:b:eth0"
	b.TransactionID = 9
	if err := book.Record(a); err != nil {
		t.Fatal(err)
	}
	if err := book.Record(b); err != nil {
		t.Fatal(err)
	}
	if removed := book.DropIdentity("4:A:eth0"); removed != 1 {
		t.Fatalf("removed=%d", removed)
	}
	if _, ok := book.Lookup(a.Identity, a.TransactionID); ok {
		t.Fatal("receipt survived drop")
	}
	if _, ok := book.Lookup(b.Identity, b.TransactionID); !ok {
		t.Fatal("other identity receipt was dropped")
	}
}
