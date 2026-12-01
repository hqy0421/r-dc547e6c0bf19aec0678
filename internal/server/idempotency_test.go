package server

import (
	"io"
	"sync"
	"testing"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/wire"
)

const testIdentity = "4:a:eth0"

// startBoundService drives discover then request and returns an active lease
// together with the ACK describing it.
func startBoundService(t *testing.T, clock *fakeClock) (*Service, Config, wire.Message) {
	t.Helper()
	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	discover := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, err := s.Handle(discover, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	request := discover
	request.Type = wire.Request
	request.Requested = offer.Assigned
	request.OfferToken = offer.OfferToken
	ack, err := s.Handle(request, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	return s, cfg, ack
}

func renewMessage(xid uint32, bound wire.Message, seconds uint32) wire.Message {
	return wire.Message{
		Type:          wire.Renew,
		Family:        wire.IPv4,
		TransactionID: xid,
		ClientID:      "a",
		BindingID:     "eth0",
		ServerID:      bound.ServerID,
		Requested:     bound.Assigned,
		LeaseSeconds:  seconds,
	}
}

func TestRenewalRetransmissionReplaysFirstACKWithoutNewGeneration(t *testing.T) {
	base := time.Unix(1000, 0).UTC()
	clock := &fakeClock{now: base}
	s, cfg, bound := startBoundService(t, clock)
	defer s.Close()

	renew := renewMessage(100, bound, 60)
	first, err := s.Handle(renew, wireAddr())
	if err != nil || first.Type != wire.Ack {
		t.Fatalf("first=%#v err=%v", first, err)
	}
	if first.LeaseSeconds != 60 {
		t.Fatalf("first window=%ds", first.LeaseSeconds)
	}
	lease, _ := s.Store().ByIdentity(testIdentity)
	if lease.Generation != 3 {
		t.Fatalf("generation after renew=%d", lease.Generation)
	}
	if s.Receipts().Len() != 1 {
		t.Fatalf("receipts=%d", s.Receipts().Len())
	}

	// The gateway retransmits the identical datagram ten seconds later.
	clock.now = base.Add(10 * time.Second)
	second, err := s.Handle(renew, wireAddr())
	if err != nil || second.Type != wire.Ack {
		t.Fatalf("replay=%#v err=%v", second, err)
	}
	if second.Assigned != first.Assigned || second.PoolID != first.PoolID {
		t.Fatalf("replay changed resource: %#v vs %#v", second, first)
	}
	if second.LeaseSeconds != 50 || second.T1Seconds != 20 {
		t.Fatalf("replayed window not absolute: lease=%ds t1=%ds", second.LeaseSeconds, second.T1Seconds)
	}
	lease, _ = s.Store().ByIdentity(testIdentity)
	if lease.Generation != 3 {
		t.Fatalf("retransmission created generation %d", lease.Generation)
	}
	scan, err := journal.Scan(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	receiptFrames, leaseFrames := 0, 0
	for _, e := range scan.Events {
		switch e.Kind {
		case journal.RenewalReceipt:
			receiptFrames++
		case journal.LeaseApplied:
			leaseFrames++
		}
	}
	if receiptFrames != 1 || leaseFrames != 3 {
		t.Fatalf("frames after replay: receipts=%d leases=%d", receiptFrames, leaseFrames)
	}
}

func TestRenewalConflictReusesTransactionRejected(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, cfg, bound := startBoundService(t, clock)
	defer s.Close()

	renew := renewMessage(100, bound, 60)
	if first, err := s.Handle(renew, wireAddr()); err != nil || first.Type != wire.Ack {
		t.Fatalf("first=%#v err=%v", first, err)
	}
	conflict := renew
	conflict.LeaseSeconds = 30
	rejected, err := s.Handle(conflict, wireAddr())
	if err != nil || rejected.Type != wire.Nak {
		t.Fatalf("conflict reply=%#v err=%v", rejected, err)
	}
	lease, _ := s.Store().ByIdentity(testIdentity)
	if lease.Generation != 3 {
		t.Fatalf("conflict advanced generation to %d", lease.Generation)
	}

	// A genuinely new transaction must still renew normally.
	fresh := renewMessage(101, bound, 30)
	again, err := s.Handle(fresh, wireAddr())
	if err != nil || again.Type != wire.Ack {
		t.Fatalf("new transaction=%#v err=%v", again, err)
	}
	lease, _ = s.Store().ByIdentity(testIdentity)
	if lease.Generation != 4 {
		t.Fatalf("generation after new transaction=%d", lease.Generation)
	}
	scan, _ := journal.Scan(cfg.JournalPath)
	if len(scan.Events) != 6 { // 4 lease frames (offer, activate, two renewals) + 2 receipt frames
		t.Fatalf("journal events=%d", len(scan.Events))
	}
}

func TestRenewalReceiptSurvivesRestart(t *testing.T) {
	base := time.Unix(2000, 0).UTC()
	clock := &fakeClock{now: base}
	s, cfg, bound := startBoundService(t, clock)

	renew := renewMessage(100, bound, 60)
	first, err := s.Handle(renew, wireAddr())
	if err != nil || first.Type != wire.Ack {
		t.Fatalf("first=%#v err=%v", first, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	clock.now = base.Add(5 * time.Second)
	s2, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Receipts().Len() != 1 {
		t.Fatalf("recovered receipts=%d", s2.Receipts().Len())
	}
	eventsAtOpen := len(scan.Events)

	second, err := s2.Handle(renew, wireAddr())
	if err != nil || second.Type != wire.Ack {
		t.Fatalf("post-restart replay=%#v err=%v", second, err)
	}
	if second.LeaseSeconds != 55 {
		t.Fatalf("post-restart window=%ds, expected the original absolute window", second.LeaseSeconds)
	}
	lease, _ := s2.Store().ByIdentity(testIdentity)
	if lease.Generation != 3 {
		t.Fatalf("restart replay created generation %d", lease.Generation)
	}
	rescanned, err := journal.Scan(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(rescanned.Events) != eventsAtOpen {
		t.Fatalf("replay appended frames: %d vs %d", len(rescanned.Events), eventsAtOpen)
	}
}

func TestExpiredReceiptIsPrunedAndRetransmissionRejected(t *testing.T) {
	base := time.Unix(3000, 0).UTC()
	clock := &fakeClock{now: base}
	s, _, bound := startBoundService(t, clock)
	defer s.Close()

	renew := renewMessage(100, bound, 60)
	if r, err := s.Handle(renew, wireAddr()); err != nil || r.Type != wire.Ack {
		t.Fatalf("renew=%#v err=%v", r, err)
	}
	clock.now = base.Add(61 * time.Second)
	if err := s.Sweep(); err != nil {
		t.Fatal(err)
	}
	if s.Receipts().Len() != 0 {
		t.Fatalf("receipts survived sweep: %d", s.Receipts().Len())
	}
	states := map[leases.State]bool{}
	for _, l := range s.Store().List() {
		states[l.State] = true
	}
	if !states[leases.Expired] {
		t.Fatalf("no expired lease recorded: %#v", states)
	}
	replay, err := s.Handle(renew, wireAddr())
	if err != nil || replay.Type != wire.Nak {
		t.Fatalf("expired retransmission=%#v err=%v", replay, err)
	}
}

func TestReleaseDropsRenewalReceipts(t *testing.T) {
	clock := &fakeClock{now: time.Unix(4000, 0).UTC()}
	s, _, bound := startBoundService(t, clock)
	defer s.Close()

	renew := renewMessage(100, bound, 60)
	if r, _ := s.Handle(renew, wireAddr()); r.Type != wire.Ack {
		t.Fatalf("renew=%#v", r)
	}
	release := wire.Message{Type: wire.Release, Family: wire.IPv4, TransactionID: 102, ClientID: "a", BindingID: "eth0", Requested: bound.Assigned}
	if r, err := s.Handle(release, wireAddr()); err != nil || r.Type != wire.Ack {
		t.Fatalf("release=%#v err=%v", r, err)
	}
	if s.Receipts().Len() != 0 {
		t.Fatalf("receipts survived release: %d", s.Receipts().Len())
	}
	if r, _ := s.Handle(renew, wireAddr()); r.Type != wire.Nak {
		t.Fatalf("late retransmission after release=%#v", r)
	}
}

func TestConcurrentDuplicateRenewalsCommitOnce(t *testing.T) {
	clock := &fakeClock{now: time.Unix(5000, 0).UTC()}
	s, _, bound := startBoundService(t, clock)
	defer s.Close()

	renew := renewMessage(100, bound, 60)
	const workers = 32
	var wg sync.WaitGroup
	results := make(chan wire.Message, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Handle(renew, wireAddr())
			if err != nil {
				t.Error(err)
				return
			}
			results <- r
		}()
	}
	wg.Wait()
	close(results)
	acks := 0
	for r := range results {
		if r.Type != wire.Ack {
			t.Fatalf("duplicate renew produced %#v", r)
		}
		acks++
	}
	if acks != workers {
		t.Fatalf("acks=%d", acks)
	}
	lease, _ := s.Store().ByIdentity(testIdentity)
	if lease.Generation != 3 {
		t.Fatalf("generation after duplicate storm=%d", lease.Generation)
	}
	if s.Receipts().Len() != 1 {
		t.Fatalf("receipts=%d", s.Receipts().Len())
	}
}

func TestRebindRetransmissionIdempotentAndIntentMismatchRejected(t *testing.T) {
	base := time.Unix(6000, 0).UTC()
	clock := &fakeClock{now: base}
	s, _, bound := startBoundService(t, clock)
	defer s.Close()

	// T2 for a 60s lease lands at 52.5s.
	clock.now = base.Add(55 * time.Second)
	rebind := renewMessage(200, bound, 60)
	rebind.Type = wire.Rebind
	first, err := s.Handle(rebind, wireAddr())
	if err != nil || first.Type != wire.Ack {
		t.Fatalf("rebind=%#v err=%v", first, err)
	}
	clock.now = base.Add(56 * time.Second)
	second, err := s.Handle(rebind, wireAddr())
	if err != nil || second.Type != wire.Ack {
		t.Fatalf("rebind replay=%#v err=%v", second, err)
	}
	if second.LeaseSeconds >= first.LeaseSeconds {
		t.Fatalf("rebind replay extended the window: first=%ds replay=%ds", first.LeaseSeconds, second.LeaseSeconds)
	}
	lease, _ := s.Store().ByIdentity(testIdentity)
	gen := lease.Generation

	// Same transaction id, opposite intent is a conflict, not a retransmission.
	renewAsRebindXID := rebind
	renewAsRebindXID.Type = wire.Renew
	if r, _ := s.Handle(renewAsRebindXID, wireAddr()); r.Type != wire.Nak {
		t.Fatalf("intent mismatch=%#v", r)
	}
	lease, _ = s.Store().ByIdentity(testIdentity)
	if lease.Generation != gen {
		t.Fatalf("intent mismatch advanced generation to %d", lease.Generation)
	}
}

func TestOfflineReplayAcceptsReceiptEvents(t *testing.T) {
	clock := &fakeClock{now: time.Unix(7000, 0).UTC()}
	s, cfg, bound := startBoundService(t, clock)
	renew := renewMessage(100, bound, 60)
	if r, _ := s.Handle(renew, wireAddr()); r.Type != wire.Ack {
		t.Fatalf("renew=%#v", r)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	scan, err := journal.Scan(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	result, err := ReplayOffline(cfg.Pools, nil, scan.Events, clock.now)
	if err != nil {
		t.Fatalf("offline replay rejected receipt events: %v", err)
	}
	if len(result.Leases.Leases) != 1 {
		t.Fatalf("leases=%d", len(result.Leases.Leases))
	}
}
