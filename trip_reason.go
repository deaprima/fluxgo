// trip_reason.go defines TripReason, the rule that moved a circuit breaker to Open
// so that callers can tell which mechanism detected a failure.

package fluxgo

// TripReason identifies the rule behind a transition to Open.
type TripReason int32

const (
	// TripNone means the circuit has never opened.
	TripNone TripReason = iota

	// TripConsecutiveErrors means Config.ConsecutiveFailures requests in a row returned an error.
	TripConsecutiveErrors

	// TripErrorRate means the error rate in the outcome window reached the adaptive threshold thetaT.
	TripErrorRate

	// TripSlowRequests means the failure rate, with slow requests counted as failures,
	// reached ThetaBase and stayed there for SlowTripDuration.
	TripSlowRequests

	// TripHalfOpenProbe means a Half-Open probe failed or did not complete in time.
	TripHalfOpenProbe
)

// String returns the reason in snake_case, the form used in logs.
func (r TripReason) String() string {
	switch r {
	case TripConsecutiveErrors:
		return "consecutive_errors"
	case TripErrorRate:
		return "error_rate"
	case TripSlowRequests:
		return "slow_requests"
	case TripHalfOpenProbe:
		return "half_open_probe"
	default:
		return "none"
	}
}
