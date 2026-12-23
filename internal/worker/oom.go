package worker

import (
	"context"
	"log/slog"
	"runtime"
	"time"
)

// WatchMemoryUsage monitors heap allocations and cancels the context or triggers GC/panic/logging if MaxMemoryMB is exceeded.
func WatchMemoryUsage(ctx context.Context, maxMemoryMB int64, log *slog.Logger, interval time.Duration) func() {
	if maxMemoryMB <= 0 {
		return func() {}
	}

	ctx, cancel := context.WithCancel(ctx)
	stopChan := make(chan struct{})

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				close(stopChan)
				return
			case <-ticker.C:
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				allocMB := int64(m.Alloc) / (1024 * 1024)
				if allocMB >= maxMemoryMB {
					log.Error("maximum memory usage exceeded, initiating OOM prevention", "alloc_mb", allocMB, "max_mb", maxMemoryMB)
					runtime.GC()
					var m2 runtime.MemStats
					runtime.ReadMemStats(&m2)
					allocAfterGC := int64(m2.Alloc) / (1024 * 1024)
					if allocAfterGC >= maxMemoryMB {
						log.Error("memory still exceeds limit after GC, aborting process", "alloc_mb", allocAfterGC, "max_mb", maxMemoryMB)
						panic("out of memory: exceeded MAX_MEMORY_MB")
					}
				}
			}
		}
	}()

	return func() {
		cancel()
		<-stopChan
	}
}
