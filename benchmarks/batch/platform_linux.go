// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"syscall"

	"golang.org/x/sys/unix"
)

// canPin says whether the benchmark can confine itself to two CPUs.
const canPin = true

// allowedCPUs lists the CPUs this process may run on.
func allowedCPUs() ([]int, error) {
	var set unix.CPUSet
	if err := unix.SchedGetaffinity(0, &set); err != nil {
		return nil, err
	}
	var out []int
	for i := 0; i < 4096; i++ {
		if set.IsSet(i) {
			out = append(out, i)
		}
	}
	return out, nil
}

// niceness is this process's nice value.
func niceness() int {
	p, _ := unix.Getpriority(unix.PRIO_PROCESS, 0)
	return 20 - p // the system call returns 20 - nice
}

// filesystem names the file system that holds path.
func filesystem(path string) string {
	var st syscall.Statfs_t
	if syscall.Statfs(path, &st) != nil {
		return ""
	}
	names := map[int64]string{0x01021994: "tmpfs", 0xEF53: "ext2/3/4", 0x58465342: "xfs", 0x9123683E: "btrfs", 0x794C7630: "overlayfs", 0x2FC12FC1: "zfs"}
	if n := names[int64(st.Type)]; n != "" {
		return n
	}
	return fmt.Sprintf("type 0x%X", int64(st.Type))
}
