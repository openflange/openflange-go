// SPDX-License-Identifier: Apache-2.0

package main

import (
	"runtime"
	"syscall"
)

// canPin: CPU affinity is Linux-only; elsewhere the benchmark runs with
// -dedicated on an otherwise idle machine.
const canPin = false

func allowedCPUs() ([]int, error) {
	out := make([]int, runtime.NumCPU())
	for i := range out {
		out[i] = i
	}
	return out, nil
}

func niceness() int {
	p, _ := syscall.Getpriority(syscall.PRIO_PROCESS, 0)
	return p
}

// filesystem names the file system that holds path (macOS and the BSDs
// report its name).
func filesystem(path string) string {
	var st syscall.Statfs_t
	if syscall.Statfs(path, &st) != nil {
		return ""
	}
	b := make([]byte, 0, len(st.Fstypename))
	for _, c := range st.Fstypename {
		if c == 0 {
			break
		}
		b = append(b, byte(c))
	}
	return string(b)
}
