# fluxgo

[![Go Reference](https://pkg.go.dev/badge/github.com/deaprima/fluxgo.svg)](https://pkg.go.dev/github.com/deaprima/fluxgo)

An adaptive circuit breaker for Go services that follows the calling pattern of
[gobreaker](https://github.com/sony/gobreaker) (`Execute`, `State`, `Counts`).

fluxgo computes a dynamic failure-rate threshold (**θₜ**) from real-time latency
signals (EWMA + P95/P99 rolling percentile) instead of relying on a fixed
threshold. The result is a circuit breaker that opens earlier when latency is
degrading and stays tolerant when the service is performing well.

## Installation

```bash
go get github.com/deaprima/fluxgo
```

## Quick Start

```go
import "github.com/deaprima/fluxgo"

cb := fluxgo.NewCircuitBreaker(fluxgo.Settings{
    Name:   "payment-service",
    Config: fluxgo.DefaultConfig(),
    OnStateChange: func(name string, from, to fluxgo.State) {
        log.Printf("[%s] %s -> %s", name, from, to)
    },
})

result, err := cb.Execute(func() (interface{}, error) {
    return callDownstream()
})
if errors.Is(err, fluxgo.ErrOpenState) {
    // circuit is open — apply fallback
} else if errors.Is(err, fluxgo.ErrTooManyRequests) {
    // circuit is half-open and probe quota is saturated
}
```

## Config Parameters

| Parameter | Default | Description |
|---|---|---|
| `Alpha` | `0.3` | EWMA smoothing factor (0 < α ≤ 1). Not tuned in the thesis experiments; still configurable. |
| `WindowSize` | `100` | Size of the rolling percentile and outcome windows. Not tuned in the thesis experiments; still configurable. |
| `PercentileTarget` | `95` | Latency percentile to track: 95 or 99. Not tuned in the thesis experiments; still configurable. |
| `W1` | `0.4` | Weight of EWMA signal in degradation ratio |
| `W2` | `0.6` | Weight of P95/P99 signal (W1 + W2 = 1) |
| `ThetaBase` | `0.6` | Baseline failure-rate threshold; also the threshold for slow requests, which latency does not lower |
| `ThetaMin` | `0.05` | Minimum adaptive threshold (clamp floor) |
| `ThetaMax` | `0.9` | Maximum adaptive threshold (clamp ceiling) |
| `WarmupDuration` | `30s` | Minimum observation period before the adaptive threshold activates. 0 = no minimum. |
| `WarmupMaxFailRate` | `0.05` | Max failure rate for a valid warmup capture |
| `RecoveryTimeout` | `60s` | Time Open before transitioning to Half-Open |
| `MinDwellTime` | `5s` | Minimum time after a transition before the circuit can trip to Open (anti-flapping) |
| `MinRequests` | `20` | Minimum volume in the outcome window before evaluating the failure rate or capturing a valid baseline |
| `ConsecutiveFailures` | `5` | Errors in a row that open the circuit regardless of the failure rate; slow requests do not count. 0 disables it. See [Consecutive Failures](#consecutive-failures). |
| `HalfOpenMaxRequests` | `1` | Probes admitted at a time while Half-Open; the circuit closes once this many succeed without being slow. A slow but successful probe frees its slot for another. See [Half-Open Probes](#half-open-probes). |
| `SlowRequestMargin` | `3.0` | Multiplier on the slow request reference; successful requests above it are classified as degraded |
| `SlowRequestReference` | `SlowRefBaseline` | Reference for slow request classification: `SlowRefBaseline` (healthy Pbase once a valid baseline is captured) or `SlowRefRecent` (current Pt). See [Slow Request Classification](#slow-request-classification). |
| `SlowTripDuration` | `1s` | How long the failure rate with slow requests counted must stay at or above its threshold, over at least `WindowSize` new outcomes, before the circuit opens. Errors are not delayed. 0 trips at once. See [Slow Trip Duration](#slow-trip-duration). |

> **Note:** avoid `PercentileTarget = 99` with `WindowSize = 100`. P99 of 100
> samples is the second largest value, which is statistically unstable. Use a
> larger window if you need P99.

## Adaptive Threshold Formula

```
R_ewma  = St / Sbase           (EWMA ratio vs healthy baseline)
R_p     = Pt / Pbase           (P95/P99 ratio vs healthy baseline)
Dt      = W1*R_ewma + W2*R_p   (weighted degradation ratio)
theta_t = clamp(ThetaBase/Dt, ThetaMin, ThetaMax)
```

When latency doubles (`Dt = 2`), `theta_t` halves — the circuit trips at half
the error rate compared to a static threshold. When latency improves
(`Dt < 1`), `theta_t` rises — the circuit becomes more tolerant.

`theta_t` applies to errors. Slow requests are compared with the threshold at
baseline latency, `clamp(ThetaBase, ThetaMin, ThetaMax)`: a slow request is
already a latency signal, and letting the same latency also lower the
threshold would count it twice, so that a burst of slow requests during a
traffic spike would trip the circuit at a fraction of `ThetaBase`.

A Closed circuit opens when any rule is met (subject to `MinDwellTime`):

- the outcome window holds at least `MinRequests` outcomes and its error rate
  reaches `theta_t`;
- the outcome window holds at least `MinRequests` outcomes, its failure rate
  (errors and slow requests) reaches `clamp(ThetaBase, ThetaMin, ThetaMax)`,
  and it has stayed there for `SlowTripDuration`;
- `ConsecutiveFailures` requests in a row have failed.

## Consecutive Failures

The failure rate is computed over a window of `WindowSize` outcomes. After a
long healthy period, a total failure must fill a large part of that window
before the rate reaches `theta_t`: with the defaults, about 60 failed requests.
Failed requests do not feed the latency signals, so `theta_t` does not drop to
help. `ConsecutiveFailures` (default 5) opens the circuit after that many errors
in a row, so a total failure is detected as fast as by gobreaker.

Only requests that `IsSuccessful` reports as failed count. Requests classified
as slow count toward the failure rate but not toward this rule, so a burst of
slow requests during a traffic spike cannot open the circuit through it. The
run restarts after any success and on every state transition.

The rule matches a gobreaker `ReadyToTrip` that returns true at
`ConsecutiveFailures >= 5`. gobreaker's default `ReadyToTrip` trips at more
than 5 consecutive failures, which is `ConsecutiveFailures = 6`.

## Slow Trip Duration

The outcome window counts requests, not time. At 5,000 requests per second, its
100 outcomes cover about 20ms of traffic, so a single short stall (CPU
throttling, a GC pause) can fill it with slow requests. Under a traffic spike,
such stalls make a healthy downstream look degraded.

When the failure rate reaches its threshold with slow requests counted as
failures, the circuit therefore opens only once that condition has held without
interruption for `SlowTripDuration` (default 1s), and the window has taken in
at least `WindowSize` new outcomes since it started. The second rule matters
under low traffic, where one burst can stay in the window for longer than
`SlowTripDuration`. A downstream that stays slow still opens the circuit, about
`SlowTripDuration` later than it would without the rule.

Errors are not delayed: if the error rate reaches `theta_t`, or
`ConsecutiveFailures` is reached, the circuit opens at once. Set
`SlowTripDuration` to 0 to open on slow requests as soon as the threshold is
reached.

## Warmup Period

Warm-up starts at the first request (not at construction) and lasts at least
`WarmupDuration` (default 30s). It also continues until the rolling percentile
window holds `WindowSize` latency samples, so the baseline is never taken from
a handful of requests; under low traffic, warm-up can therefore last longer
than `WarmupDuration`. During warm-up, the circuit trips on the static `ThetaBase` threshold, preventing
false trips on cold-start traffic, or on `ConsecutiveFailures`. This is comparable to gobreaker with a custom
`ReadyToTrip` that trips at 5 consecutive failures or at a 0.6 failure ratio over
at least `MinRequests` requests.

A baseline is captured as valid only when the circuit is Closed, the outcome
window holds at least `MinRequests` outcomes, and the failure rate is below
`WarmupMaxFailRate`. Otherwise the current signals are kept as a temporary
fallback baseline, and fluxgo keeps trying to capture a valid one.

## Anti-Flapping

fluxgo enforces a minimum dwell time (`MinDwellTime`). After any transition, the
circuit cannot trip from Closed to Open until `MinDwellTime` has elapsed. This prevents rapid oscillation when the
failure rate hovers near the adaptive threshold.

> **Note:** `MinDwellTime` is an implementation safeguard not described in the
> original circuit breaker design. It is documented as a justified deviation
> because it prevents instability at the cost of slightly delaying re-trip.

## Half-Open Probes

Each probe has one of three results:

| Probe | Result |
|---|---|
| Fails (`IsSuccessful` reports an error) | The circuit reopens for another `RecoveryTimeout` |
| Succeeds within the slow limit | Counts as a success; the circuit closes once `HalfOpenMaxRequests` probes have succeeded |
| Succeeds but is classified as slow | Inconclusive: the probe frees its slot, another probe is admitted, and the circuit stays Half-Open |

A single slow probe is weak evidence either way. Reopening on it kept a healthy
downstream that was only slowed down by load cut off for another
`RecoveryTimeout`; closing on it let full traffic through to a downstream that
was still degraded. While probes stay slow, the circuit therefore keeps probing
with at most `HalfOpenMaxRequests` requests at a time, rejects the others with
`ErrTooManyRequests`, and closes on the first probe that is not slow, as soon
as latency is back to normal.

## Half-Open Timeout

If every Half-Open probe slot is taken and the newest probe was admitted
`RecoveryTimeout` ago without a result (for example, because the downstream
hangs and the caller sets no timeout), the circuit returns to Open instead of
rejecting requests with `ErrTooManyRequests` forever. Slow probes that complete
keep the circuit Half-Open for as long as they last. A late result from such a probe is ignored,
and a new probe is admitted after the next `RecoveryTimeout`.

## Recovery Behavior

When a probe succeeds and the circuit moves from Half-Open to Closed, the EWMA
and rolling percentile are reset, because they still describe the degradation
that tripped the circuit. The healthy baseline (`Sbase`, `Pbase`) is kept.

Until the rolling window holds `MinRequests` new latency samples, the circuit
trips on the static `ThetaBase` threshold, and slow request classification is
inactive with `SlowRefRecent` (`SlowRefBaseline` keeps classifying, because
`Pbase` does not depend on the reset window). After that, the adaptive threshold
resumes with signals that reflect the downstream's current behavior. This
prevents a recovered service from being tripped again by stale latency data.

Latencies of requests admitted before the latest state transition are ignored,
just like their outcomes.

## Slow Request Classification

Beyond explicit errors, fluxgo classifies a successful request as **degraded** if
its latency exceeds the reference × `SlowRequestMargin` (by default, the
healthy-state P95 × 3.0). A degraded request is counted as a failure in the
internal failure rate.

```
latency > Pbase × 3.0  →  treated as failure internally
                           result/error returned to caller is unchanged
```

**Rules:**
- Classification is inactive during warmup; with `SlowRefRecent`, it is also inactive while the rolling window holds fewer than `MinRequests` latencies (for example, right after recovery)
- The percentile snapshot is taken **before** the current latency enters the window (no self-comparison)
- The result and error values returned by `Execute()` to the caller are **not affected**
- Degraded requests are observable via `Snapshot().DegradedRequests`

**Reference (`SlowRequestReference`):**

| Mode | Reference | Behavior |
|---|---|---|
| `SlowRefBaseline` (default) | `Pbase × SlowRequestMargin` | Detects gradual degradation; sustained spikes above the margin are also classified as slow |
| `SlowRefRecent` | `Pt × SlowRequestMargin` | Tolerant of gradual change, but the reference rises with the latency, so a degradation without errors never trips the circuit |

`SlowRefBaseline` uses the baseline only once a valid one has been captured;
during warm-up and while only a fallback baseline exists, it behaves like
`SlowRefRecent`.

> **Note:** fluxgo needs a failure signal (an error or a slow request) to trip.
> Rising latency on its own only lowers the threshold `theta_t`; with
> `SlowRefRecent`, a downstream that becomes slower without returning errors
> keeps the circuit closed.

**Limitations:**

- The baseline is captured once and never recaptured. With `SlowRefBaseline`,
  a downstream that becomes permanently slower than `Pbase × SlowRequestMargin`
  (for example, after a deployment) keeps its requests classified as slow and
  can keep the circuit tripping. Raise `SlowRequestMargin` or create a new
  `CircuitBreaker` if the healthy latency changes.
- Without errors, the circuit opens only once slow requests make up
  `ThetaBase` of the window (60 of 100 by default), however slow they are. A
  downstream where only a minority of requests becomes slow keeps the circuit
  closed; with errors on top, `theta_t` still falls with the latency.
- While a downstream stays slow without errors, the circuit stays Half-Open
  after the first `RecoveryTimeout` and keeps sending it `HalfOpenMaxRequests`
  requests at a time. Callers get `ErrTooManyRequests` instead of
  `ErrOpenState` during that time.

## Ignoring Errors

By default, any non-nil error counts as a failure. Use `Settings.IsSuccessful`
(same semantics as gobreaker) to count errors that do not indicate a
downstream failure as successes:

```go
cb := fluxgo.NewCircuitBreaker(fluxgo.Settings{
    Config: fluxgo.DefaultConfig(),
    IsSuccessful: func(err error) bool {
        return err == nil || errors.Is(err, context.Canceled)
    },
})
```

The error is still returned to the caller unchanged. If the request panics or
calls `runtime.Goexit`, it is always recorded as a failure.

## Observability

`Snapshot()` returns a point-in-time read-only view of all internal signals:

```go
snap := cb.Snapshot()
fmt.Println(snap.State)            // Closed / Open / HalfOpen
fmt.Println(snap.St)               // current EWMA latency (ms)
fmt.Println(snap.Pt)               // current P95/P99 (ms)
fmt.Println(snap.ThetaT)           // current adaptive threshold
fmt.Println(snap.FailureRate)      // current failure rate
fmt.Println(snap.DegradedRequests) // slow requests classified as degraded
fmt.Println(snap.IsWarmingUp)      // warmup still active?
```

This is intended for the testbed's `GET /debug/cb` endpoint and external
dashboard tooling. All fields are read under their respective component locks.

### Trip reason

`LastTripReason()` reports which rule opened the circuit most recently:

| Value | Rule |
|---|---|
| `consecutive_errors` | `ConsecutiveFailures` errors in a row |
| `error_rate` | Error rate reached the adaptive threshold θt |
| `slow_requests` | Failure rate, with slow requests counted, reached `ThetaBase` for `SlowTripDuration` |
| `half_open_probe` | A Half-Open probe failed or timed out |
| `none` | The circuit has never opened |

The reason is set before `OnStateChange` runs, so the callback can log it:

```go
OnStateChange: func(name string, from, to fluxgo.State) {
    if to == fluxgo.StateOpen {
        log.Printf("%s opened: %s", name, cb.LastTripReason())
    }
},
```

It is also available as `Snapshot().LastTripReason`.

## Algorithm Complexity

| Component | Time | Space |
|---|---|---|
| EWMA update | O(1) | O(1) |
| Rolling Percentile update | O(n) | O(n) (zero-allocation) |
| Rolling Percentile read (`Percentiles`/`Current`) | O(1) | O(1) |
| Threshold calculation | O(1) | O(1) |
| `Execute()` total overhead | O(n) per call | O(n) |

where `n = Config.WindowSize` (default 100).

Benchmark on Apple M4 (macOS, Go 1.27, 10 threads), all with 0 allocations. Run `make bench` and `make bench-compare` to reproduce;
absolute numbers vary by machine and load.

| Benchmark | fluxgo | gobreaker v1.0.0 |
|---|---|---|
| `Execute()` Closed, serial | ~160 ns | ~70 ns |
| `Execute()` Closed, parallel | ~290 ns | ~250 ns |
| `Execute()` Open (fast reject) | ~120 ns | ~120 ns |
| `RollingPercentile.Update()` | ~22 ns | — |

## API Compatibility with gobreaker

fluxgo follows gobreaker's calling pattern, so code that calls `Execute`, `State`,
and `Counts` needs little change. It is not a drop-in replacement: `Settings`
differs, and the trip decision is the adaptive threshold rather than a callback.

| gobreaker | fluxgo | Note |
|---|---|---|
| `NewCircuitBreaker(Settings)` | `NewCircuitBreaker(Settings)` | Different `Settings` type; panics on invalid `Config` |
| `cb.Execute(req)` | `cb.Execute(req)` | Same signature |
| `cb.State()` | `cb.State()` | Same three states |
| `cb.Counts()` | `cb.Counts()` | Same fields, different meaning: totals cover the breaker's lifetime (not cleared on state change), `TotalFailures` includes slow requests, and values saturate at `math.MaxUint32` |
| `Settings.Name` | `Settings.Name` | Same |
| `Settings.OnStateChange` | `Settings.OnStateChange` | Same signature, with fluxgo's `State` type |
| `Settings.IsSuccessful` | `Settings.IsSuccessful` | Same semantics; nil counts only nil errors as success |
| `Settings.MaxRequests` | `Config.HalfOpenMaxRequests` | Same role |
| `Settings.Timeout` | `Config.RecoveryTimeout` | Same role |
| `Settings.ReadyToTrip` | — | Replaced by the adaptive threshold and `Config.ConsecutiveFailures` |
| `Settings.Interval` | — | The outcome window is count-based |
| `cb.Name()`, `TwoStepCircuitBreaker` | — | Not provided |
| `ErrOpenState` | `ErrOpenState` | Same sentinel error |
| `ErrTooManyRequests` | `ErrTooManyRequests` | Same sentinel error when the Half-Open probe quota is reached |
| — | `cb.Snapshot()` | fluxgo-only: observability accessor |
| — | `cb.LastTripReason()` | fluxgo-only: rule behind the last trip |

## Mode Switching for Testbed (CB_MODE)

For experiment comparison, the testbed application uses a `CB_MODE` environment
variable to select between `fluxgo` and `gobreaker` at startup without changing
application code:

```bash
CB_MODE=fluxgo    ./testbed   # use adaptive circuit breaker
CB_MODE=gobreaker ./testbed   # use static circuit breaker (control group)
```

> **Note:** `CB_MODE` is read at the **testbed level only** — it is not part of
> the fluxgo library. fluxgo has no dependency on gobreaker.

## Author

fluxgo is developed as part of a thesis research project on adaptive circuit
breakers for Go microservices.

**Dea Primatama**
GitHub: [@deaprima](https://github.com/deaprima)

For questions or feedback, open an issue on
[GitHub Issues](https://github.com/deaprima/fluxgo/issues).


