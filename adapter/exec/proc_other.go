//go:build !unix

package exec

import (
	"fmt"
	osexec "os/exec"
)

func setProcAttr(cmd *osexec.Cmd) {}

// terminate has no graceful equivalent here; the process is killed.
func terminate(cmd *osexec.Cmd) {
	if cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

func kill(cmd *osexec.Cmd) {
	if cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

func exitDescription(xe *osexec.ExitError) string {
	return fmt.Sprintf("exited with status %d", xe.ExitCode())
}
