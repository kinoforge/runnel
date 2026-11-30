package cgroup

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadLimit(t *testing.T) {
	dir := t.TempDir()
	write := func(name, v string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	cases := map[string]int64{"524288000\n": 524288000, "max\n": 0, "9223372036854771712": 0, "": 0}
	for v, want := range cases {
		if got := readLimit([]string{write("limit", v)}); got != want {
			t.Errorf("%q: got %d want %d", v, got, want)
		}
	}
	if got := readLimit([]string{filepath.Join(dir, "missing"), write("v1", "1048576")}); got != 1<<20 {
		t.Errorf("fallback: got %d", got)
	}
}

func TestReadUsageLeavesOutReclaimableCache(t *testing.T) {
	dir := t.TempDir()
	write := func(name, v string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	v2 := [2]string{write("current", "197496832\n"), write("stat", "anon 175357952\nfile 20217856\ninactive_file 12173312\n")}
	if got := readUsage([][2]string{v2}); got != 197496832-12173312 {
		t.Errorf("v2: got %d", got)
	}
	v1 := [2]string{write("usage", "1048576"), write("stat1", "cache 10\ninactive_file 0\ntotal_inactive_file 4096\n")}
	if got := readUsage([][2]string{{filepath.Join(dir, "missing"), v2[1]}, v1}); got != 1048576 {
		t.Errorf("v1 fallback: got %d", got)
	}
	if got := readUsage([][2]string{{write("small", "10"), write("big", "inactive_file 99\n")}}); got != 0 {
		t.Errorf("never negative: got %d", got)
	}
}
