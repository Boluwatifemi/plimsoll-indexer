package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// orderedReceiver records the hash each accepted TOML change carries, and
// refuses the first refuse[hash] attempts at each.
type orderedReceiver struct {
	refuse   map[string]int
	accepted []string
	times    []time.Time
}

func (o *orderedReceiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var p TOMLChangedPayload
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if o.refuse[p.NewHash] > 0 {
		o.refuse[p.NewHash]--
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	o.accepted = append(o.accepted, p.NewHash)
	o.times = append(o.times, p.OccurredAt)
}

// Every endpoint receives events in the order they were emitted, whatever
// retries some of them need. An event that exhausts its retries goes to the
// dead-letter queue without holding up later ones, so it arrives out of order
// only when an operator retries it (#367).
func TestDeliveryOrderMatchesEmissionOrder(t *testing.T) {
	const secret = "receiver-secret"
	const events = 20
	codec := testCodec(t)
	ciphertext, err := codec.Encrypt(secret)
	if err != nil {
		t.Fatal(err)
	}
	dead := "h07"
	receivers := []*orderedReceiver{
		{},
		{refuse: map[string]int{"h00": 1, "h03": maxRetries, "h04": 2, "h19": 1}},
		{refuse: map[string]int{dead: maxRetries + 1}},
	}
	subs := &testSubscriptionStore{}
	for i, rec := range receivers {
		srv := httptest.NewServer(rec)
		defer srv.Close()
		subs.webhooks = append(subs.webhooks, store.Webhook{
			ID: int64(i + 1), URL: srv.URL, SecretHash: SecretHash(secret), SecretCiphertext: ciphertext,
		})
	}
	d := NewDispatcher(subs, codec)
	d.RetryDelay = 0
	clock := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	d.Now = func() time.Time { clock = clock.Add(time.Millisecond); return clock }

	var emitted []string
	for i := range events {
		hash := fmt.Sprintf("h%02d", i)
		emitted = append(emitted, hash)
		err := d.TOMLChanged(context.Background(), "GISSUER", "issuer.example", "old", hash)
		if (err != nil) != (hash == dead) {
			t.Fatalf("event %s: err = %v", hash, err)
		}
	}
	withoutDead := slices.DeleteFunc(slices.Clone(emitted), func(h string) bool { return h == dead })
	for i, want := range [][]string{emitted, emitted, withoutDead} {
		if got := receivers[i].accepted; !slices.Equal(got, want) {
			t.Errorf("endpoint %d received %v, want %v", i+1, got, want)
		}
		if !slices.IsSortedFunc(receivers[i].times, time.Time.Compare) {
			t.Errorf("endpoint %d: occurred_at goes backwards: %v", i+1, receivers[i].times)
		}
	}

	if len(subs.dlq) != 1 {
		t.Fatalf("dead-letter queue has %d entries, want 1", len(subs.dlq))
	}
	if _, err := d.RetryWebhookDLQ(context.Background(), 3, subs.dlq[0].ID); err != nil {
		t.Fatal(err)
	}
	late := receivers[2]
	if late.accepted[len(late.accepted)-1] != dead || !late.times[len(late.times)-1].Before(late.times[len(late.times)-2]) {
		t.Fatalf("a retried event must arrive last with its original occurred_at: %v", late.accepted)
	}
}
