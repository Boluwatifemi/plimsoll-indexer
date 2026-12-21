package store

import (
	"context"
	"testing"
	"time"
)

func TestCheckConnection(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	h, err := s.CheckConnection(ctx)
	if err != nil || h.Latency <= 0 || h.Pool.Max <= 0 {
		t.Fatalf("health = %+v, %v", h, err)
	}

	// With every connection taken the check waits, and reports the full pool.
	for range h.Pool.Max {
		conn, err := s.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
	}
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	h, err = s.CheckConnection(short)
	if err == nil || h.Pool.InUse != h.Pool.Max || h.Pool.Idle != 0 {
		t.Fatalf("exhausted pool = %+v, %v; want an error and every connection in use", h, err)
	}
}

func TestCheckConnectionOnAClosedPool(t *testing.T) {
	s, _ := openStore(t)
	s.Close()
	if _, err := s.CheckConnection(context.Background()); err == nil {
		t.Fatal("a closed pool is reported healthy")
	}
}

func TestIngestStreamLockCoordinatesReplicas(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	unlock, acquired, err := s.TryIngestStreamLock(ctx, "coverage")
	if err != nil || !acquired {
		t.Fatalf("first lock = acquired %v, err %v", acquired, err)
	}
	defer unlock()

	_, acquired, err = s.TryIngestStreamLock(ctx, "coverage")
	if err != nil || acquired {
		t.Fatalf("duplicate lock = acquired %v, err %v; want busy", acquired, err)
	}
	otherUnlock, acquired, err := s.TryIngestStreamLock(ctx, "reporters")
	if err != nil || !acquired {
		t.Fatalf("independent stream lock = acquired %v, err %v", acquired, err)
	}
	otherUnlock()
}
