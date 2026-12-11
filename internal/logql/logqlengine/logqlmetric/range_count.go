package logqlmetric

import (
	"time"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

// CountOverTimeSteps counts an ordered input whose labels have already been projected onto the
// final groups. It retains counts by expiration step instead of keeping individual points.
func CountOverTimeSteps(
	iter iterators.Iterator[SampledEntry],
	start, end time.Time,
	step, window time.Duration,
) StepIterator {
	if step == 0 {
		step = time.Second
	}
	base := rangeAggIterator{
		iter:     iter,
		stepper:  newStepper(start, end, step),
		interval: window,
	}
	return &countRangeIterator{
		rangeAggIterator: base,
		groups:           make(map[logqlabels.GroupingKey]rangeCount),
		expires:          make(map[uint64]map[logqlabels.GroupingKey]uint64),
	}
}

type rangeCount struct {
	labels logqlabels.AggregatedLabels
	count  uint64
}

type countRangeIterator struct {
	rangeAggIterator
	groups  map[logqlabels.GroupingKey]rangeCount
	expires map[uint64]map[logqlabels.GroupingKey]uint64
	index   uint64
}

func (i *countRangeIterator) Next(result *Step) bool {
	current, ok := i.stepper.next()
	if !ok {
		return false
	}

	for key, count := range i.expires[i.index] {
		group := i.groups[key]
		group.count -= count
		if group.count == 0 {
			delete(i.groups, key)
		} else {
			i.groups[key] = group
		}
	}
	delete(i.expires, i.index)

	windowStart := current.Add(-i.interval)
	for i.nextSample(windowStart, current) {
		i.add(current)
	}

	result.Timestamp = otelstorage.NewTimestampFromTime(current)
	result.Samples = result.Samples[:0]
	for _, group := range i.groups {
		result.Samples = append(result.Samples, Sample{Data: float64(group.count), Set: group.labels})
	}
	i.index++
	return true
}

func (i *countRangeIterator) add(current time.Time) {
	key := i.entry.Set.Key()
	group, ok := i.groups[key]
	if !ok {
		group.labels = i.entry.Set
	}
	group.count++
	i.groups[key] = group

	expires := i.entry.Timestamp.AsTime().Add(i.interval)
	if expires.After(i.stepper.end) {
		return
	}
	// A sample expires on the first step at or after its timestamp plus the window.
	// nextSample accepted it into this step, so the distance is strictly positive.
	distance := expires.Sub(current)
	step := i.index + uint64(1+(distance-1)/i.stepper.step)
	bucket := i.expires[step]
	if bucket == nil {
		bucket = make(map[logqlabels.GroupingKey]uint64)
		i.expires[step] = bucket
	}
	bucket[key]++
}
