package worker

import (
	"io"
	"os"
	"path/filepath"
	"time"
)

type LogConfig struct {
	LogPath           string
	MaxSizeMB         int64
	MaxBackups        int
	RetentionDuration time.Duration
}

func ConfigureLogRotation(cfg LogConfig) (io.Writer, error) {
	if cfg.LogPath == "" {
		return os.Stdout, nil
	}

	cleanedPath := filepath.Clean(cfg.LogPath)
	// #nosec G302 G304
	f, err := os.OpenFile(cleanedPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}

	go func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for range ticker.C {
			cleanOldLogs(cfg.LogPath, cfg.RetentionDuration)
		}
	}()

	return io.MultiWriter(os.Stdout, f), nil
}

func cleanOldLogs(logPath string, retention time.Duration) {
	if retention <= 0 {
		return
	}
	dir := filepath.Dir(logPath)
	base := filepath.Base(logPath)
	// #nosec G304
	root, err := os.Open(dir)
	if err != nil {
		return
	}
	defer root.Close()
	_ = filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() && filepath.Base(path) != base && time.Since(info.ModTime()) > retention {
			rel, relErr := filepath.Rel(dir, path)
			if relErr == nil {
				// #nosec G122
				_ = os.Remove(filepath.Join(dir, rel))
			}
		}
		return nil
	})
}
