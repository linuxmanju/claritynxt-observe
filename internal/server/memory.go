// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// AvailableMemory returns the memory this process may use: the cgroup limit when running
// in a container, otherwise the machine's total memory. ok is false if neither is known
// (e.g. macOS), in which case callers keep conservative fixed defaults.
func AvailableMemory() (bytes uint64, source string, ok bool) {
	// cgroup v2
	if b, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		if v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64); err == nil {
			return v, "cgroup memory.max", true
		}
	}
	// cgroup v1 (very large values mean "no limit")
	if b, err := os.ReadFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); err == nil {
		if v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64); err == nil && v < 1<<60 {
			return v, "cgroup memory.limit_in_bytes", true
		}
	}
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, "", false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 2 && fields[0] == "MemTotal:" {
			if kb, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				return kb * 1024, "/proc/meminfo", true
			}
		}
	}
	return 0, "", false
}

// memoryBudget picks defaults for the Lance memory pool (index builds) and the index cache:
// 25% and 15% of available memory, clamped to [256 MiB, 4 GiB] and [128 MiB, 2 GiB].
func memoryBudget(avail uint64, ok bool) (pool, cache uint64) {
	if !ok {
		return 1 << 30, 512 << 20 // unknown: conservative
	}
	clamp := func(v, lo, hi uint64) uint64 { return max(lo, min(v, hi)) }
	// The index cache holds the FTS/scalar indexes of recent windows (~50 MB per million
	// rows): bigger machines give it a quarter of memory so a day of indexes stays resident.
	cachePct := uint64(15)
	if avail >= 8<<30 {
		cachePct = 25
	}
	return clamp(avail/4, 256<<20, 4<<30), clamp(avail*cachePct/100, 128<<20, 32<<30)
}

// diskCacheBudget resolves DiskCacheBytes: auto = half the free space on the data dir's
// filesystem (measured at start), off when negative or not on object storage.
func (c *Config) diskCacheBudget() int64 {
	if c.DiskCacheBytes < 0 || !strings.Contains(c.StorageRoot, "://") {
		return 0
	}
	if c.DiskCacheBytes > 0 {
		return c.DiskCacheBytes
	}
	if err := os.MkdirAll(c.DataDir, 0o755); err != nil {
		return 0
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(c.DataDir, &st); err != nil {
		return 0
	}
	return int64(st.Bavail) * int64(st.Bsize) / 2
}

// tailDir is where hot tails live: <data-dir>/tail for object-storage roots ("" = off).
func (c *Config) tailDir() string {
	if c.NoHotTail || !strings.Contains(c.StorageRoot, "://") {
		return ""
	}
	return filepath.Join(c.DataDir, "tail")
}
