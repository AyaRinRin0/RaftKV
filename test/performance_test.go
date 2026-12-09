package test

import (
	"fmt"
	"sort"
	"testing"
	"time"
)

// TestPerformanceBaselineMemory measures the same workload with in-memory
// storage to separate Raft overhead from disk fsync cost.
func TestPerformanceBaselineMemory(t *testing.T) {
	e := newMemoryEnv(t, 3)
	defer e.c.Shutdown()

	e.waitLeader(3 * time.Second)
	for i := 0; i < 10; i++ {
		e.put(fmt.Sprintf("warmup-%d", i), "v", "perf-mem", uint64(i+1), 5*time.Second)
	}

	const n = 1000
	latencies := make([]time.Duration, 0, n)
	startAll := time.Now()

	for i := 0; i < n; i++ {
		key := fmt.Sprintf("perf-mem-%d", i)
		start := time.Now()
		e.put(key, "value", "perf-mem", uint64(i+100), 5*time.Second)
		latencies = append(latencies, time.Since(start))
	}
	total := time.Since(startAll)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencies[len(latencies)*50/100]
	p99Index := len(latencies)*99/100 - 1
	if p99Index < 0 {
		p99Index = 0
	}
	p99 := latencies[p99Index]
	throughput := float64(n) / total.Seconds()

	t.Logf("performance baseline (memory): nodes=3 operations=%d total=%s throughput=%.1f ops/s p50=%s p99=%s",
		n, total.Round(time.Millisecond), throughput, p50.Round(time.Microsecond), p99.Round(time.Microsecond))
}

// TestPerformanceBaseline measures a single-client sequential write workload
// on a 3-node file-backed cluster. It logs throughput and latency percentiles
// for the test report instead of asserting environment-dependent thresholds.
func TestPerformanceBaseline(t *testing.T) {
	e := newFileEnv(t, 3, 1000)
	defer e.c.Shutdown()

	e.waitLeader(3 * time.Second)

	for i := 0; i < 10; i++ {
		e.put(fmt.Sprintf("warmup-%d", i), "v", "perf", uint64(i+1), 5*time.Second)
	}

	const n = 200
	latencies := make([]time.Duration, 0, n)
	startAll := time.Now()

	for i := 0; i < n; i++ {
		key := fmt.Sprintf("perf-%d", i)
		start := time.Now()
		e.put(key, "value", "perf", uint64(i+100), 5*time.Second)
		latencies = append(latencies, time.Since(start))
	}
	total := time.Since(startAll)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencies[len(latencies)*50/100]
	p99Index := len(latencies)*99/100 - 1
	if p99Index < 0 {
		p99Index = 0
	}
	p99 := latencies[p99Index]
	throughput := float64(n) / total.Seconds()

	t.Logf("performance baseline: nodes=3 operations=%d total=%s throughput=%.1f ops/s p50=%s p99=%s",
		n, total.Round(time.Millisecond), throughput, p50.Round(time.Microsecond), p99.Round(time.Microsecond))

	if p99 > 5*time.Second {
		t.Fatalf("p99 latency %s is unexpectedly high", p99)
	}
}
