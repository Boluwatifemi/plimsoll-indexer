package worker

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"
)

func TestWatchMemoryUsageDisabled(t *testing.T) {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	stop := WatchMemoryUsage(context.Background(), 0, log, time.Millisecond)
	stop()
}
