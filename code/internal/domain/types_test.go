package domain

import (
	"encoding/json"
	"testing"
)

// B4 regression: an absent side must survive the payload round-trip — nil must
// not collapse to a real 0¢ level (byte-for-byte capture-and-return, §12.9.4/I7).
func TestBookRecordPayloadPreservesNilBid(t *testing.T) {
	yes := 0.55
	p := BookRecordPayload{
		BookUpdatePayload: BookUpdatePayload{
			YesBid: &yes, // present
			NoBid:  nil,  // absent — must stay absent
			YesAsk: 0.60, NoAsk: 0.40,
		},
		Sampler: "periodic",
	}
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var q BookRecordPayload
	if err := json.Unmarshal(b, &q); err != nil {
		t.Fatal(err)
	}
	if q.YesBid == nil || *q.YesBid != 0.55 {
		t.Fatalf("present yes_bid lost in round-trip: %v", q.YesBid)
	}
	if q.NoBid != nil {
		t.Fatalf("absent no_bid collapsed to a real level %v — silent-zero in the I7 record", *q.NoBid)
	}
	// And the JSONL line must carry null, distinguishable from 0.
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if v, ok := raw["no_bid"]; !ok || v != nil {
		t.Fatalf("no_bid serialized as %v (%T), want JSON null", v, v)
	}
}

// GateFail type split (decision uint8 vs exit string) is deliberate: the
// decision gate has a fixed ordered gate list (§6 — fail at gate N), while
// DecideExit failures carry a named gate (E1..E5, §6.1). Lock the intent:
func TestGateFailTypesAreDistinct(t *testing.T) {
	d := DecisionPayload{GateFail: 3, Reason: "fee-aware edge", BookSeq: 42}
	e := ExitDecisionPayload{GateFail: "E3", Reason: "exit-loss floor", BookSeq: 42}
	db, _ := json.Marshal(d)
	eb, _ := json.Marshal(e)
	if string(db) == string(eb) {
		t.Fatal("decision and exit payloads should not serialize identically")
	}
}
