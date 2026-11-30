package runnel

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kinoforge/runnel/internal/spec"
)

var errDown = errors.New("connection refused")

type downSource struct {
	mu       sync.Mutex
	job      *Job
	finishes int
	beatsOK  bool
	finishFn func(int) error
	done     chan Outcome
}

func (s *downSource) Claim(context.Context, string, []string, int, time.Duration) ([]*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.job == nil {
		return nil, nil
	}
	j := s.job.Clone()
	j.State = StateRunning
	s.job = nil
	return []*Job{j}, nil
}

func (s *downSource) Extend(context.Context, string, []string, time.Duration) ([]string, error) {
	if s.beatsOK {
		return nil, nil
	}
	return nil, errDown
}

func (s *downSource) Finish(_ context.Context, _ string, _ *Job, o Outcome) error {
	s.mu.Lock()
	s.finishes++
	n := s.finishes
	s.mu.Unlock()
	if err := s.finishFn(n); err != nil {
		return err
	}
	s.done <- o
	return nil
}

func (s *downSource) Jobs(context.Context, []string) ([]*Job, error) { return nil, nil }

func (s *downSource) Wake(context.Context) <-chan struct{} { return nil }

func (s *downSource) tries() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finishes
}

type finishedObserver chan time.Time

func (finishedObserver) Started(*Job) {}

func (f finishedObserver) Finished(*Job, Outcome, time.Duration) { f <- time.Now() }

func runDown(t *testing.T, src *downSource, obs finishedObserver) (time.Time, context.CancelFunc) {
	t.Helper()
	src.job = &Job{ID: NewID(), Queue: "q", Kind: "k", MaxAttempts: 3}
	w := NewSourceWorker(src, WorkerConfig{Queues: []string{"q"}, Concurrency: 1, Lease: minLease, PollInterval: 5 * time.Millisecond, ShutdownTimeout: time.Second, Observer: obs})
	w.HandleFunc("k", func(context.Context, *Job) error { return nil })
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	start := time.Now()
	go func() { stopped <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("run: %v", err)
		}
	})
	return start, cancel
}

func TestFinishRetriesWhileTheLeaseLives(t *testing.T) {
	spec.Rule(t, "L06")
	src := &downSource{beatsOK: true, done: make(chan Outcome, 1), finishFn: func(n int) error {
		if n <= 8 {
			return errDown
		}
		return nil
	}}
	runDown(t, src, make(finishedObserver, 1))
	select {
	case o := <-src.done:
		if o.Kind != OutcomeDone || src.tries() != 9 {
			t.Fatalf("finished %s after %d tries, want done after 9", o.Kind, src.tries())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("outcome never reported after %d tries", src.tries())
	}
}

func TestFinishGivesUpWhenTheLeaseWouldEnd(t *testing.T) {
	spec.Rule(t, "L06")
	src := &downSource{done: make(chan Outcome, 1), finishFn: func(int) error { return errDown }}
	obs := make(finishedObserver, 1)
	start, _ := runDown(t, src, obs)
	select {
	case at := <-obs:
		took := at.Sub(start)
		if took < minLease-time.Second/2 || took > minLease+time.Second {
			t.Fatalf("gave up after %v and %d tries, want about the %v lease", took, src.tries(), minLease)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("still retrying after %d tries", src.tries())
	}
}

func TestFinishStopsWhenTheServerRefusesTheOutcome(t *testing.T) {
	spec.Rule(t, "L06")
	for _, refusal := range []error{ErrInvalid, ErrFinal, ErrNotFound, ErrConflict} {
		src := &downSource{beatsOK: true, done: make(chan Outcome, 1), finishFn: func(int) error { return refusal }}
		obs := make(finishedObserver, 1)
		runDown(t, src, obs)
		select {
		case <-obs:
			if src.tries() != 1 {
				t.Fatalf("%v: tried %d times, want 1", refusal, src.tries())
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%v: still retrying after %d tries", refusal, src.tries())
		}
	}
}
