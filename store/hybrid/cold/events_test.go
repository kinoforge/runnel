package cold_test

import (
	"runtime"
	"testing"

	"github.com/kinoforge/runnel/store/hybrid/cold"
)

func TestDroppingEventsOneByOneKeepsReadsSmall(t *testing.T) {
	s, err := cold.Open(t.TempDir(), cold.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if _, err := s.Put([]cold.Job{job(1, 5, 100, "a")}); err != nil {
		t.Fatal(err)
	}
	const n = 2000
	for seq := int64(1); seq <= n; seq++ {
		if err := s.PutEvents("acme", []cold.Event{{Seq: seq, Data: []byte{1}}}); err != nil {
			t.Fatal(err)
		}
		if err := s.DropEvents("acme", seq-1); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DropEvents("acme", 10); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, ok, err := s.Get("acme", id(1)); err != nil || !ok {
		t.Fatalf("get %v %v", ok, err)
	}
	runtime.ReadMemStats(&after)
	if got := after.TotalAlloc - before.TotalAlloc; got > 1<<20 {
		t.Fatalf("one read after %d drops allocated %d bytes", n, got)
	}
	evs, err := s.Events("acme", -1, 10)
	if err != nil || len(evs) != 1 || evs[0].Seq != n {
		t.Fatalf("left %+v %v", evs, err)
	}
}
