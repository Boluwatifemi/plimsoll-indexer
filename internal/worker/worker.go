package worker

import (
	"context"
	"log/slog"
	"runtime"
	"time"
)

type Config struct {
	MaxMemoryBytes uint64
}

func MonitorMemory(ctx context.Context, cfg Config, logger *slog.Logger) {
	if cfg.MaxMemoryBytes == 0 {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			if m.Alloc >= cfg.MaxMemoryBytes {
				logger.Error("maximum memory usage exceeded, forcing GC and preemptive measures", "alloc", m.Alloc, "max", cfg.MaxMemoryBytes)
				runtime.GC()
			}
		}
	}
}
