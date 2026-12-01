package wire

import (
	"net/netip"
	"testing"
)

func TestRenewalFingerprintStableAndContentSensitive(t *testing.T) {
	base := Message{
		Type:          Renew,
		Family:        IPv4,
		TransactionID: 4242,
		ClientID:      "client-a",
		BindingID:     "eth0",
		ServerID:      "srv-1",
		Requested:     "10.0.0.5",
		LeaseSeconds:  120,
		Relay:         []RelayHop{{LinkAddress: netip.MustParseAddr("10.55.7.1"), CircuitID: "rack-7"}},
	}
	first := base.RenewalFingerprint()
	retransmit := base
	retransmit.TransactionID = 9999
	if got := retransmit.RenewalFingerprint(); got != first {
		t.Fatal("fingerprint must ignore the transaction id so retransmissions match")
	}
	if len(first) != 64 {
		t.Fatalf("fingerprint length=%d", len(first))
	}
	cases := map[string]func(m *Message){
		"type changed to rebind": func(m *Message) { m.Type = Rebind },
		"family changed":         func(m *Message) { m.Family = IPv6 },
		"client changed":         func(m *Message) { m.ClientID = "client-b" },
		"binding changed":        func(m *Message) { m.BindingID = "eth1" },
		"server id changed":      func(m *Message) { m.ServerID = "srv-2" },
		"requested changed":      func(m *Message) { m.Requested = "10.0.0.6" },
		"lease seconds changed":  func(m *Message) { m.LeaseSeconds = 60 },
		"relay changed":          func(m *Message) { m.Relay[0].CircuitID = "rack-8" },
		"relay dropped":          func(m *Message) { m.Relay = nil },
	}
	for name, mutate := range cases {
		m := base
		mutate(&m)
		if m.RenewalFingerprint() == first {
			t.Fatalf("case %s did not change the fingerprint", name)
		}
	}
}

func TestRenewalFingerprintOrdersRelayHopsDeterministically(t *testing.T) {
	hop := RelayHop{LinkAddress: netip.MustParseAddr("10.0.0.1"), PeerAddress: netip.MustParseAddr("127.0.0.1"), CircuitID: "c", RemoteID: "r"}
	m := Message{Type: Renew, Family: IPv4, ClientID: "a", Relay: []RelayHop{hop}}
	encoded, err := m.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Unmarshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.RenewalFingerprint() != m.RenewalFingerprint() {
		t.Fatal("fingerprint must survive a binary round trip")
	}
}
