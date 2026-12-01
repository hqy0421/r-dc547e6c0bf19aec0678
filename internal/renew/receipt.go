package renew

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// RenewalReceipt is the durable idempotency record of one accepted renew or
// rebind transaction. Retransmissions carrying the same identity, transaction
// id, and request fingerprint replay the stored ACK instead of writing a new
// lease generation. The stored timing is absolute, so a restarted server
// returns the same window the client was first granted.
type RenewalReceipt struct {
	Identity      string    `json:"identity"`
	TransactionID uint32    `json:"transaction_id"`
	Intent        Intent    `json:"intent"`
	Fingerprint   string    `json:"fingerprint"`
	LeaseID       string    `json:"lease_id"`
	Generation    uint64    `json:"generation"`
	PoolID        string    `json:"pool_id"`
	Resource      string    `json:"resource"`
	ServerID      string    `json:"server_id"`
	AcquiredAt    time.Time `json:"acquired_at"`
	T1At          time.Time `json:"t1_at"`
	T2At          time.Time `json:"t2_at"`
	ExpiresAt     time.Time `json:"expires_at"`
	CreatedAt     time.Time `json:"created_at"`
}

func (r RenewalReceipt) Key() string { return ReceiptKey(r.Identity, r.TransactionID) }

func (r RenewalReceipt) Validate() error {
	if strings.TrimSpace(r.Identity) == "" {
		return errors.New("renew: receipt has no identity")
	}
	if strings.TrimSpace(r.Fingerprint) == "" {
		return errors.New("renew: receipt has no request fingerprint")
	}
	if r.Intent != Renew && r.Intent != Rebind {
		return fmt.Errorf("renew: receipt has unknown intent %q", r.Intent)
	}
	if r.LeaseID == "" || r.Generation == 0 || r.PoolID == "" || r.Resource == "" {
		return errors.New("renew: receipt does not identify the granted lease")
	}
	if r.AcquiredAt.IsZero() || r.T1At.IsZero() || r.T2At.IsZero() || r.ExpiresAt.IsZero() || r.CreatedAt.IsZero() {
		return errors.New("renew: receipt has incomplete timing")
	}
	if r.T1At.Before(r.AcquiredAt) || r.T2At.Before(r.T1At) || r.ExpiresAt.Before(r.T2At) {
		return errors.New("renew: receipt timing is not monotonic")
	}
	return nil
}

// Live reports whether the receipt may still be replayed at now. A receipt
// expires together with the absolute window of the lease it acknowledged.
func (r RenewalReceipt) Live(now time.Time) bool { return now.Before(r.ExpiresAt) }

// ReceiptKey names a receipt independently of casing, matching the identity
// index used by the lease store.
func ReceiptKey(identity string, transaction uint32) string {
	return strings.ToLower(strings.TrimSpace(identity)) + "#" + fmt.Sprintf("%d", transaction)
}

// ReceiptBook is the in-memory index of durable renewal receipts. All server
// handling is serialized by the service mutex, but the book keeps its own lock
// so snapshots and tests can read it without reaching into service state.
type ReceiptBook struct {
	mu       sync.RWMutex
	byKey    map[string]RenewalReceipt
	byID     map[string]map[string]struct{}
	earliest time.Time
}

func NewReceiptBook() *ReceiptBook {
	return &ReceiptBook{byKey: map[string]RenewalReceipt{}, byID: map[string]map[string]struct{}{}}
}

// Record stores a receipt. It is meant to be called only after the receipt has
// been durably committed; replay reuses the same path, where the newest frame
// for a key supersedes the older one.
func (b *ReceiptBook) Record(r RenewalReceipt) error {
	if err := r.Validate(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := r.Key()
	if old, ok := b.byKey[key]; ok {
		delete(b.byID[identityOf(old.Identity)], key)
	}
	b.byKey[key] = r
	identity := strings.ToLower(r.Identity)
	if b.byID[identity] == nil {
		b.byID[identity] = map[string]struct{}{}
	}
	b.byID[identity][key] = struct{}{}
	b.recomputeEarliestLocked()
	return nil
}

func (b *ReceiptBook) Lookup(identity string, transaction uint32) (RenewalReceipt, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	r, ok := b.byKey[ReceiptKey(identity, transaction)]
	return r, ok
}

// PruneExpired drops every receipt whose acknowledged window has elapsed. A
// later transaction may then reuse the freed transaction id without colliding
// with a stale reply.
func (b *ReceiptBook) PruneExpired(now time.Time) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	removed := 0
	for key, r := range b.byKey {
		if r.Live(now) {
			continue
		}
		delete(b.byKey, key)
		delete(b.byID[strings.ToLower(r.Identity)], key)
		removed++
	}
	b.recomputeEarliestLocked()
	return removed
}

// DropIdentity removes all receipts for an identity. Release, decline, and
// expiry make the acknowledged window unreachable, so its receipts must never
// answer a late retransmission.
func (b *ReceiptBook) DropIdentity(identity string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	identity = strings.ToLower(identity)
	keys := b.byID[identity]
	removed := len(keys)
	for key := range keys {
		delete(b.byKey, key)
	}
	delete(b.byID, identity)
	b.recomputeEarliestLocked()
	return removed
}

func (b *ReceiptBook) Len() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.byKey)
}

// NextExpiry returns the earliest receipt expiry, or false when the book is
// empty. It lets callers schedule pruning without scanning every entry.
func (b *ReceiptBook) NextExpiry() (time.Time, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.earliest.IsZero() {
		return time.Time{}, false
	}
	return b.earliest, true
}

func (b *ReceiptBook) Snapshot() []RenewalReceipt {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]RenewalReceipt, 0, len(b.byKey))
	for _, r := range b.byKey {
		out = append(out, r)
	}
	return out
}

func (b *ReceiptBook) recomputeEarliestLocked() {
	b.earliest = time.Time{}
	for _, r := range b.byKey {
		if b.earliest.IsZero() || r.ExpiresAt.Before(b.earliest) {
			b.earliest = r.ExpiresAt
		}
	}
}

func identityOf(identity string) string { return strings.ToLower(strings.TrimSpace(identity)) }
