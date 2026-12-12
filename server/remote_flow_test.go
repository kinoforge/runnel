package server_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/kinoforge/runnel"
	"github.com/kinoforge/runnel/internal/spec"
	"github.com/kinoforge/runnel/remote"
)

func step(t *testing.T, kind string, opts ...runnel.Option) *runnel.Job {
	t.Helper()
	j, err := runnel.NewJob("media", kind, nil, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestRemoteClientEnqueuesFlows(t *testing.T) {
	spec.Rule(t, "F07", "F03", "F04", "F05")
	srv, _ := setup(t)
	call(t, srv, admin, "PUT", "/v1/namespaces/media", nil)
	prod := remote.New(srv.URL, key(t, srv, "media", "producer", "reader"), "media")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	first, err := prod.EnqueueFlow(ctx, runnel.NewFlow().
		Add("download", step(t, "download", runnel.Unique("video-7", time.Hour))).
		Add("transcode", step(t, "transcode"), "download").
		Add("publish", step(t, "publish"), "transcode"))
	if err != nil || len(first) != 3 {
		t.Fatalf("flow: %v %v", first, err)
	}
	transcode, err := prod.Get(ctx, first["transcode"].ID)
	if err != nil || transcode.State != runnel.StateBlocked || !slices.Equal(transcode.DependsOn, []string{first["download"].ID}) {
		t.Fatalf("transcode %+v %v, want blocked on download %s", transcode, err, first["download"].ID)
	}

	again, err := prod.EnqueueFlow(ctx, runnel.NewFlow().
		Add("fetch", step(t, "download", runnel.Unique("video-7", time.Hour))).
		Add("thumb", step(t, "thumb"), "fetch"))
	if err != nil || !again["fetch"].Duplicate || again["fetch"].ID != first["download"].ID {
		t.Fatalf("second flow %+v %v, want fetch to be the held download %s", again, err, first["download"].ID)
	}
	thumb, _ := prod.Get(ctx, again["thumb"].ID)
	if thumb == nil || !slices.Equal(thumb.DependsOn, []string{first["download"].ID}) {
		t.Fatalf("thumb %+v, want it to wait on the held download", thumb)
	}

	if _, err := prod.Cancel(ctx, first["download"].ID); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{first["transcode"].ID, first["publish"].ID, again["thumb"].ID} {
		j, err := prod.Wait(ctx, id)
		if err != nil || j.State != runnel.StateCancelled {
			t.Fatalf("dependant %s: %+v %v, want cancelled", id, j, err)
		}
	}

	for name, f := range map[string]*runnel.Flow{
		"cycle":        runnel.NewFlow().Add("a", step(t, "a"), "b").Add("b", step(t, "b"), "a"),
		"unknown step": runnel.NewFlow().Add("a", step(t, "a"), "missing"),
		"no steps":     runnel.NewFlow(),
	} {
		if _, err := prod.EnqueueFlow(ctx, f); !errors.Is(err, runnel.ErrInvalid) {
			t.Fatalf("%s: %v, want ErrInvalid", name, err)
		}
	}
}
