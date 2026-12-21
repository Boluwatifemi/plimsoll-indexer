package worker

import (
	"errors"
	"testing"
	"time"
)

func TestHealthRegistryScoring(t *testing.T) {
	reg := NewHealthRegistry([]string{"http://fast", "http://slow"})

	reg.Record("http://fast", 10*time.Millisecond, nil)
	reg.Record("http://slow", 500*time.Millisecond, errors.New("fail"))

	best := reg.BestEndpoints()
	if len(best) != 2 || best[0] != "http://fast" {
		t.Fatalf("expected http://fast first, got %v", best)
	}
}
