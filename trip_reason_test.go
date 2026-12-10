package fluxgo

import (
	"testing"
	"time"
)

func TestTripReason_String(t *testing.T) {
	for reason, want := range map[TripReason]string{
		TripNone:              "none",
		TripConsecutiveErrors: "consecutive_errors",
		TripErrorRate:         "error_rate",
		TripSlowRequests:      "slow_requests",
		TripHalfOpenProbe:     "half_open_probe",
	} {
		if got := reason.String(); got != want {
			t.Errorf("TripReason(%d).String() = %q, want %q", reason, got, want)
		}
	}
}

// assertTripReason checks that cb is Open and that the given rule opened it.
func assertTripReason(t *testing.T, cb *CircuitBreaker, want TripReason) {
	t.Helper()
	if cb.State() != StateOpen {
		t.Fatalf("State() = %v, want Open", cb.State())
	}
	if got := cb.LastTripReason(); got != want {
		t.Errorf("LastTripReason() = %v, want %v", got, want)
	}
	if got := cb.Snapshot().LastTripReason; got != want {
		t.Errorf("Snapshot().LastTripReason = %v, want %v", got, want)
	}
}

func TestCircuitBreaker_TripReason_NoneBeforeFirstTrip(t *testing.T) {
	cb, _ := newSlowTripBreaker(t, time.Second)
	if got := cb.LastTripReason(); got != TripNone {
		t.Errorf("LastTripReason() = %v, want none before any trip", got)
	}
}

func TestCircuitBreaker_TripReason_ConsecutiveErrors(t *testing.T) {
	cb, _ := newSlowTripBreaker(t, time.Second)
	for i := 0; i < cb.cfg.ConsecutiveFailures; i++ {
		executeWithLatency(cb, 10*time.Millisecond, false)
	}
	assertTripReason(t, cb, TripConsecutiveErrors)
}

func TestCircuitBreaker_TripReason_ErrorRate(t *testing.T) {
	cb, _ := newSlowTripBreaker(t, time.Second)
	// Three errors out of four, never five in a row: the error rate reaches
	// thetaT before the consecutive-errors rule can apply.
	for i := 0; i < 400 && cb.State() == StateClosed; i++ {
		executeWithLatency(cb, 10*time.Millisecond, i%4 == 3)
	}
	assertTripReason(t, cb, TripErrorRate)
}

func TestCircuitBreaker_TripReason_SlowRequests(t *testing.T) {
	cb, clock := newSlowTripBreaker(t, time.Second)
	// Every request succeeds but is above the 30ms slow limit.
	sendEvery(cb, clock, 1000, 5*time.Millisecond, 50*time.Millisecond, true)
	assertTripReason(t, cb, TripSlowRequests)
}

func TestCircuitBreaker_TripReason_HalfOpenProbe(t *testing.T) {
	cb, _ := newHalfOpenSlowTripBreaker(t)
	executeWithLatency(cb, 10*time.Millisecond, false)
	assertTripReason(t, cb, TripHalfOpenProbe)
}

func TestCircuitBreaker_TripReason_VisibleInOnStateChange(t *testing.T) {
	var cb *CircuitBreaker
	got := TripNone
	cfg := DefaultConfig()
	cfg.MinDwellTime = 0
	cb = NewCircuitBreaker(Settings{
		Name:   "test",
		Config: cfg,
		OnStateChange: func(_ string, _, to State) {
			if to == StateOpen {
				got = cb.LastTripReason()
			}
		},
	})
	for i := 0; i < cfg.ConsecutiveFailures; i++ {
		cb.Execute(func() (interface{}, error) { return nil, errDownstream })
	}
	if got != TripConsecutiveErrors {
		t.Errorf("LastTripReason() in OnStateChange = %v, want %v", got, TripConsecutiveErrors)
	}
}
