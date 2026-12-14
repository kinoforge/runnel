package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/kinoforge/runnel"
	"github.com/kinoforge/runnel/internal/spec"
	"github.com/kinoforge/runnel/remote"
)

func TestRemoteClientReadsEventsInOrderAfterANumber(t *testing.T) {
	spec.Rule(t, "M05", "X01")
	srv, _ := setup(t)
	call(t, srv, admin, "PUT", "/v1/namespaces/media", nil)
	call(t, srv, admin, "PUT", "/v1/namespaces/other", nil)
	media := remote.New(srv.URL, key(t, srv, "media", "producer", "reader"), "media")
	other := remote.New(srv.URL, key(t, srv, "other", "producer", "reader"), "other")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var ids []string
	for range 3 {
		in, err := media.Enqueue(ctx, "media", "thumb", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := media.Cancel(ctx, in.ID); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, in.ID)
	}
	if in, err := other.Enqueue(ctx, "media", "thumb", nil); err != nil {
		t.Fatal(err)
	} else if _, err := other.Cancel(ctx, in.ID); err != nil {
		t.Fatal(err)
	}

	all, err := media.Events(ctx, 0, 0)
	if err != nil || len(all) != 3 {
		t.Fatalf("events %+v %v, want the three of media", all, err)
	}
	for i, ev := range all {
		if ev.JobID != ids[i] || ev.State != runnel.StateCancelled || ev.Kind != "thumb" || (i > 0 && ev.Seq <= all[i-1].Seq) {
			t.Fatalf("event %d %+v, want job %s cancelled after the one before", i, ev, ids[i])
		}
	}
	rest, err := media.Events(ctx, all[0].Seq, 1)
	if err != nil || len(rest) != 1 || rest[0].JobID != ids[1] {
		t.Fatalf("after the first, one: %+v %v, want job %s", rest, err, ids[1])
	}
	none, err := media.Events(ctx, all[2].Seq, 0)
	if err != nil || len(none) != 0 {
		t.Fatalf("after the last: %+v %v", none, err)
	}
}
