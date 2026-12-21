package store

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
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

func TestWaitForWriteCapacityBlocksUntilPoolHasRoom(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	stats := s.pool.Stat()
	conns := make([]*pgxpool.Conn, 0, stats.MaxConns())
	for range stats.MaxConns() {
		conn, err := s.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
	}
	defer func() {
		for _, conn := range conns {
			conn.Release()
		}
	}()

	done := make(chan error, 1)
	go func() { done <- s.WaitForWriteCapacity(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("WaitForWriteCapacity returned while pool was full: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	conns[0].Release()
	conns = conns[1:]
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WaitForWriteCapacity: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitForWriteCapacity did not return after a connection was released")
	}
}
