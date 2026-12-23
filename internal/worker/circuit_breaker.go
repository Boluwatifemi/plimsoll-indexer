package worker

import (
	"errors"
	"sync"
	"time"
)

var ErrCircuitOpen = errors.New("circuit breaker is open")

type CircuitBreaker struct {
	mu               sync.Mutex
	failureCount     int
	failureThreshold int
	resetTimeout     time.Duration
	state            string // closed, open, half-open
	lastFailure      time.Time
}

func NewCircuitBreaker(failureThreshold int, resetTimeout time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		failureThreshold: failureThreshold,
		resetTimeout:     resetTimeout,
		state:            "closed",
	}
}

func (cb *CircuitBreaker) Execute(fn func() error) error {
	cb.mu.Lock()
	now := time.Now()

	if cb.state == "open" {
		if now.Sub(cb.lastFailure) > cb.resetTimeout {
			cb.state = "half-open"
		} else {
			cb.mu.Unlock()
			return ErrCircuitOpen
		}
	}
	cb.mu.Unlock()

	err := fn()

	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		cb.failureCount++
		cb.lastFailure = time.Now()
		if cb.state == "half-open" || cb.failureCount >= cb.failureThreshold {
			cb.state = "open"
		}
		return err
	}

	// Success
	cb.failureCount = 0
	cb.state = "closed"
	return nil
}
