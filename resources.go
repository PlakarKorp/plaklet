package plaklet

import (
	"context"
	"runtime"
	"time"

	"github.com/PlakarKorp/go-sysinfo"
)

// resourceSampler tracks this plaklet process's own CPU and memory over time.
// One plaklet process serves one job, so process-level usage is the job's usage.
//
// It self-decimates to stay bounded: once it fills to MaxResourceSamples it
// halves resolution (keeping every other sample) and doubles the stride, so the
// buffer spans the whole run at ~a few KB regardless of duration. Samples carry
// absolute timestamps since spacing becomes non-uniform.
type resourceSampler struct {
	collector *sysinfo.Collector
	samples   []ResourceSample
	stride    int
	tick      int
}

func newResourceSampler() *resourceSampler {
	// NewProcess only fails for a missing pid, impossible for our own; fall back
	// to nil so sampling becomes a no-op rather than a hard failure.

	collector := sysinfo.NewCollector(
		sysinfo.WithSections(sysinfo.SectionProcess),
	)

	return &resourceSampler{collector: collector, stride: 1}
}

func (r *resourceSampler) sample() {
	if r.collector == nil {
		return
	}

	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	info, err := r.collector.Collect(ctx)
	if err != nil {
		return
	}

	r.record(ResourceSample{
		At:          time.Now().UnixMilli(),
		CPUPercent:  info.Process.CPUPercent,
		MemoryBytes: info.Process.RSS,
	})
}

func (r *resourceSampler) record(s ResourceSample) {
	r.tick++
	if r.tick < r.stride {
		return
	}
	r.tick = 0

	r.samples = append(r.samples, s)
	if len(r.samples) > MaxResourceSamples {
		r.decimate()
	}
}

func (r *resourceSampler) decimate() {
	kept := make([]ResourceSample, 0, len(r.samples)/2+1)
	for i := 0; i < len(r.samples); i += 2 {
		kept = append(kept, r.samples[i])
	}
	r.samples = kept
	r.stride *= 2
}

// numCPU is the ceiling the whole-process CPUPercent is read against.
func (r *resourceSampler) numCPU() int { return runtime.NumCPU() }

func (r *resourceSampler) snapshot() []ResourceSample {
	if len(r.samples) == 0 {
		return nil
	}
	out := make([]ResourceSample, len(r.samples))
	copy(out, r.samples)
	return out
}
