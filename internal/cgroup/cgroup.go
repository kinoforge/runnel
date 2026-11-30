package cgroup

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// cgroup v1 reports no limit as a number near the largest int64.
const noLimit = 1 << 60

var (
	limitFiles = []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"}
	usageFiles = [][2]string{{"/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory.stat"},
		{"/sys/fs/cgroup/memory/memory.usage_in_bytes", "/sys/fs/cgroup/memory/memory.stat"}}
)

func MemoryLimit() int64 { return readLimit(limitFiles) }

func MemoryUsage() int64 { return readUsage(usageFiles) }

func readLimit(paths []string) int64 {
	for _, path := range paths {
		if n := readInt(path); n > 0 && n < noLimit {
			return n
		}
	}
	return 0
}

func readUsage(pairs [][2]string) int64 {
	for _, p := range pairs {
		if n := readInt(p[0]); n > 0 {
			return max(0, n-inactiveFile(p[1]))
		}
	}
	return 0
}

func readInt(path string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func inactiveFile(path string) int64 {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		name, v, _ := strings.Cut(sc.Text(), " ")
		if name == "inactive_file" || name == "total_inactive_file" {
			n, _ := strconv.ParseInt(v, 10, 64)
			return n
		}
	}
	return 0
}
