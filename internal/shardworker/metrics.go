package shardworker

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// workerLabels are the labels shared by every worker metric. placement is
// "leader" (one instance per shard) or "replica" (one per replica), so the number
// of running instances to expect per shard is known from the series itself.
var workerLabels = []string{"node", "application", "shard", "replica", "worker", "placement"}

var (
	// workerRunning is 1 while a worker's Run is executing.
	workerRunning = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "monstera_worker_running",
		Help: "1 while a shard worker's Run is executing",
	}, workerLabels)

	// workerExitsTotal counts why worker instances ended. The reason is a
	// StopCause, or one of "error", "panic" and "returned" for exits the worker
	// chose itself.
	workerExitsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "monstera_worker_exits_total",
		Help: "Number of shard worker instances that ended, by reason",
	}, append(append([]string{}, workerLabels...), "reason"))

	// workerTicksTotal counts RunEvery ticks by result (ok, error, timeout).
	workerTicksTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "monstera_worker_ticks_total",
		Help: "Number of shard worker ticks, by result",
	}, append(append([]string{}, workerLabels...), "result"))

	// workerLastSuccess is the unix time of the last tick that returned nil. Alert
	// on time() minus it to catch a worker that fails every tick.
	workerLastSuccess = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "monstera_worker_last_success_timestamp_seconds",
		Help: "Unix time of the last shard worker tick that succeeded",
	}, workerLabels)

	// workerLastProgress is the unix time of the last tick end or Progress call.
	// Alert on time() minus it to catch a worker that hangs.
	workerLastProgress = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "monstera_worker_last_progress_timestamp_seconds",
		Help: "Unix time of the last progress report of a shard worker",
	}, workerLabels)

	// workerLeaked counts abandoned worker instances that are still alive: they
	// ignored cancellation past WorkerStopTimeout.
	workerLeaked = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "monstera_worker_leaked_instances",
		Help: "Abandoned shard worker instances that have not returned yet",
	}, workerLabels)

	// workerStartDuration measures a worker being wanted to Run called, which is
	// dominated by the warm-up: the Barrier of a leader, the wait for a follower
	// replica to catch up.
	workerStartDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:                            "monstera_worker_start_duration_seconds",
		Help:                            "Time from a worker being wanted to its Run being called",
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: time.Hour,
	}, workerLabels)

	// workerProposalsTotal counts updates proposed by workers by result (ok,
	// error, halted, not_leader, enqueue_timeout, frozen), separately from client
	// traffic.
	workerProposalsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "monstera_worker_proposals_total",
		Help: "Number of updates proposed by shard workers, by result",
	}, append(append([]string{}, workerLabels...), "result"))

	// workerHandoffsTotal counts the times a replica handed its leadership to
	// another one because too many abandoned instances of a leader worker kept it
	// from running here (result: ok, error).
	workerHandoffsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "monstera_worker_leadership_handoffs_total",
		Help: "Number of times leadership was handed off because a shard worker was blocked by abandoned instances",
	}, append(append([]string{}, workerLabels...), "result"))

	// workerStopTimeoutsTotal counts instances that outlived WorkerStopTimeout.
	workerStopTimeoutsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "monstera_worker_stop_timeouts_total",
		Help: "Number of shard workers that did not stop within the stop timeout",
	}, workerLabels)
)

// Collectors returns the worker metrics for registration.
func Collectors() []prometheus.Collector {
	return []prometheus.Collector{
		workerRunning,
		workerExitsTotal,
		workerTicksTotal,
		workerLastSuccess,
		workerLastProgress,
		workerLeaked,
		workerStartDuration,
		workerProposalsTotal,
		workerHandoffsTotal,
		workerStopTimeoutsTotal,
	}
}
