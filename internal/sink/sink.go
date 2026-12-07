// Package sink defines the result of a storage write shared by the OpenSearch
// and Prometheus sinks.
package sink

// Result summarizes one Write call. Every item handed to Write ends up in
// exactly one of Written, Duplicates or Dropped.
type Result struct {
	// Written is the number of items newly stored.
	Written int
	// Duplicates is the number of items the store already had (redelivery).
	Duplicates int
	// Dropped counts items the store rejected permanently, by reason. They are
	// not retried.
	Dropped map[string]int
	// Retries is the number of retry attempts made (requests or items).
	Retries int
}

// AddDropped increments a drop reason.
func (r *Result) AddDropped(reason string, n int) {
	if n == 0 {
		return
	}
	if r.Dropped == nil {
		r.Dropped = map[string]int{}
	}
	r.Dropped[reason] += n
}
