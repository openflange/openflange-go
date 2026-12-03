//go:build unix

package main

import (
	"os"

	"golang.org/x/sys/unix"
)

func termWidth() int {
	if ws, err := unix.IoctlGetWinsize(int(os.Stderr.Fd()), unix.TIOCGWINSZ); err == nil && ws.Col > 20 {
		return int(ws.Col)
	}
	return 80
}
