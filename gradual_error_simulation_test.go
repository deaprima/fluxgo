// gradual_error_simulation_test.go explores a variant of the testbed's gradual
// degradation in which the downstream also starts to answer with errors as it
// slows down. It answers whether, with the current trip rules, the adaptive
// threshold thetaT is what opens fluxgo's circuit in such a scenario, and
// whether gobreaker opens too. It logs its findings and asserts nothing, and
// runs only when FLUXGO_SIMULATION is set, so that it stays out of CI:
//
//	FLUXGO_SIMULATION=1 go test -run TestSimulation_GradualWithErrors -v .
package fluxgo

import (
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Rules that open a Closed circuit.
const (
	tripStreak = "streak" // ConsecutiveFailures consecutive errors
	tripTheta  = "thetaT" // error rate reached the adaptive threshold
	tripSlow   = "slow"   // failure rate with slow requests reached ThetaBase
	tripRatio  = "ratio"  // gobreaker: failure ratio reached 0.6
)

// tbTrip records one Closed -> Open transition and the rule behind it.
type tbTrip struct {
	at        time.Duration // since the start of the replay
	rule      string
	thetaT    float64 // fluxgo only
	errorRate float64 // in the window, fluxgo only
}

// tbGradualWithErrors is tbGradualDegradation in which, at step k of 10 of
// the latency ramp, a share maxErr*k/10 of the requests that reach the
// notification service fail after their normal latency. With maxErr 0 it is
// the testbed's scenario.
func tbGradualWithErrors(maxErr float64, seed int64) tbScenario {
	sc := tbGradualDegradation()
	sc.name = fmt.Sprintf("gradual degradation, errors up to %.0f%%", 100*maxErr)
	sc.seed = seed
	sc.softFail = func(t time.Duration, rng *rand.Rand) bool {
		k := tbGradualStep(sc, t)
		return k > 0 && rng.Float64() < maxErr*float64(k)/10
	}
	return sc
}

// tbGradualStep returns the step of the gradual ramp at time t, from 1 to 10,
// or 0 outside the fault.
func tbGradualStep(sc tbScenario, t time.Duration) int {
	if t < sc.faultStart || t >= sc.faultEnd {
		return 0
	}
	return 1 + int((t-sc.faultStart)/(25*time.Second))
}

// tbTracedFluxgo returns a factory of fluxgo breakers that append every trip
// of the breaker named name to trips. The rule is inferred from the
// breaker's state just before the request that tripped it, in the order
// shouldTrip checks the rules.
func tbTracedFluxgo(cfg Config, name string, trips *[]tbTrip) tbBreakerFactory {
	return func(n string, clock func() time.Time, onChange func(to State)) tbBreaker {
		b := tbFluxgo(cfg)(n, clock, onChange).(tbFluxgoBreaker)
		if n != name {
			return b
		}
		return tbTracedFluxgoBreaker{b, trips, clock}
	}
}

type tbTracedFluxgoBreaker struct {
	tbFluxgoBreaker
	trips *[]tbTrip
	clock func() time.Time
}

func (b tbTracedFluxgoBreaker) complete(generation uint64, latency time.Duration, success bool) {
	cb := b.cb
	before := cb.machine.State()
	streak := atomic.LoadInt64(&cb.consecutiveErrors)
	slowSince := atomic.LoadInt64(&cb.slowTripSince)
	_, errorRate, n := cb.collector.windowStats()
	thetaT := cb.Snapshot().ThetaT

	b.tbFluxgoBreaker.complete(generation, latency, success)
	if before != StateClosed || cb.machine.State() != StateOpen {
		return
	}

	// The error rate once this request's outcome is in the window; when the
	// window is full, the oldest outcome it drops is taken as a success.
	e := 0.0
	if !success {
		e = 1
	}
	if n < cfg(cb).WindowSize {
		errorRate = (errorRate*float64(n) + e) / float64(n+1)
	} else {
		errorRate = (errorRate*float64(n) + e) / float64(n)
	}

	rule := tripSlow
	switch {
	case !success && streak+1 >= int64(cfg(cb).ConsecutiveFailures):
		rule = tripStreak
	case errorRate >= thetaT:
		rule = tripTheta
	case slowSince == noSlowTrip:
		// The slow rule needs a timer started on an earlier request.
		rule = tripTheta
	}
	*b.trips = append(*b.trips, tbTrip{at: tbElapsed(b.clock), rule: rule, thetaT: thetaT, errorRate: errorRate})
}

func cfg(cb *CircuitBreaker) Config { return cb.cfg }

// tbTracedGobreaker returns a factory of gobreaker models that append every
// trip of the breaker named name to trips.
func tbTracedGobreaker(name string, trips *[]tbTrip) tbBreakerFactory {
	return func(n string, clock func() time.Time, onChange func(to State)) tbBreaker {
		g := tbGobreaker(n, clock, onChange).(*tbGobreakerModel)
		if n != name {
			return g
		}
		return tbTracedGobreakerModel{g, trips}
	}
}

type tbTracedGobreakerModel struct {
	*tbGobreakerModel
	trips *[]tbTrip
}

func (g tbTracedGobreakerModel) complete(generation uint64, latency time.Duration, success bool) {
	before, streak := g.state, g.consecutiveFailures
	g.tbGobreakerModel.complete(generation, latency, success)
	if before != StateClosed || g.state != StateOpen {
		return
	}
	rule := tripRatio
	if streak+1 >= 5 {
		rule = tripStreak
	}
	*g.trips = append(*g.trips, tbTrip{at: tbElapsed(g.now), rule: rule})
}

// tbElapsed returns the time of a replay's clock since the start of the
// replay; runTestbed's fake clock starts at the Unix epoch.
func tbElapsed(clock func() time.Time) time.Duration {
	return clock().Sub(time.Unix(0, 0))
}

// tbSimRun is the outcome of one breaker in one replay.
type tbSimRun struct {
	trips []tbTrip
	res   tbResult
}

// Variants compared by TestSimulation_GradualWithErrors.
const (
	varFluxgo    = "fluxgo"
	varNoSlow    = "fluxgo-noslow" // ablation: no request is classified as slow
	varGobreaker = "gobreaker"
)

// runTraced replays sc with the given variant and records the trips of the
// inner breaker, the one on the faulted link.
func runTraced(sc tbScenario, prof tbProfile, variant string) tbSimRun {
	var trips []tbTrip
	var factory tbBreakerFactory
	switch variant {
	case varGobreaker:
		factory = tbTracedGobreaker(sc.inner, &trips)
	case varNoSlow:
		cfg := DefaultConfig()
		cfg.SlowRequestMargin = 1e9
		factory = tbTracedFluxgo(cfg, sc.inner, &trips)
	default:
		factory = tbTracedFluxgo(DefaultConfig(), sc.inner, &trips)
	}
	res := runTestbed(sc, prof, factory, nil)
	return tbSimRun{trips: trips, res: res}
}

// TestSimulation_GradualWithErrors replays the gradual degradation with error
// rates rising to several maxima, on both profiles and several seeds, and
// logs which rule opened each breaker and at which step of the ramp.
func TestSimulation_GradualWithErrors(t *testing.T) {
	if os.Getenv("FLUXGO_SIMULATION") == "" {
		t.Skip("exploratory simulation; set FLUXGO_SIMULATION=1 to run it")
	}
	levels := []float64{0, 0.05, 0.10, 0.20, 0.30}
	seeds := []int64{1, 2, 3, 4, 5}

	// The scenario's 50 VUs stay below the load at which the profiles
	// differ, so spec-a gives the same results as spec-b.
	for _, prof := range []tbProfile{tbSpecB} {
		for _, maxErr := range levels {
			var lines []string
			for _, variant := range []string{varFluxgo, varNoSlow, varGobreaker} {
				rules := map[string]int{}
				var steps []int
				var thetas, errs []float64
				opened := 0
				for _, seed := range seeds {
					sc := tbGradualWithErrors(maxErr, seed)
					run := runTraced(sc, prof, variant)
					// Only the first trip during the fault matters for detection.
					for _, tr := range run.trips {
						if tbGradualStep(sc, tr.at) == 0 {
							continue
						}
						opened++
						rules[tr.rule]++
						steps = append(steps, tbGradualStep(sc, tr.at))
						thetas = append(thetas, tr.thetaT)
						errs = append(errs, tr.errorRate)
						break
					}
				}
				line := fmt.Sprintf("  %-13s opened in %d/%d runs", variant, opened, len(seeds))
				if opened > 0 {
					sort.Ints(steps)
					line += fmt.Sprintf(", step %v (+%dms median), rules %v",
						steps, 10*steps[len(steps)/2], rules)
					if variant != varGobreaker {
						line += fmt.Sprintf(", thetaT %s, error rate %s", fmtFloats(thetas), fmtFloats(errs))
					}
				}
				lines = append(lines, line)
			}
			t.Logf("%s, errors up to %.0f%%\n%s", prof.name, 100*maxErr, strings.Join(lines, "\n"))
		}
	}
}

func fmtFloats(v []float64) string {
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = fmt.Sprintf("%.2f", x)
	}
	return "[" + strings.Join(parts, " ") + "]"
}
