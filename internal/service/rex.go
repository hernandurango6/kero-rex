package service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"time"
)

// This file manages rex server as a service of the user's, beside kerod's
// own: `rex server install` sets it up (a systemd user unit with
// socket activation on Linux, a Windows Service on Windows), and kerod's
// unit then depends on it, since the thin kerod delegates its sessions to
// rex.
//
// rex server install needs no sudo for a personal server: it writes
// ~/.config/systemd/user/rex.socket and rex.service, and enables lingering
// itself. On Windows it needs an administrator's terminal for the service,
// or --user for a logon task.

// rexCommand is the rex executable: $KERO_REX, else rex on the PATH,
// else "rex" for the error a missing one gives.
func rexCommand() string {
	if s := envOr("KERO_REX", ""); s != "" {
		return s
	}
	if p, err := exec.LookPath("rex"); err == nil {
		return p
	}
	return "rex"
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// RexInstalled reports whether rex is on the PATH or at $KERO_REX.
func RexInstalled() bool {
	if os.Getenv("KERO_REX") != "" {
		return true
	}
	_, err := exec.LookPath("rex")
	return err == nil
}

// RexStatus is what `rex server status` says, parsed for the fields the
// service cares about.
type RexStatus struct {
	Running  bool
	Endpoint string
	Version  string
	PID      int
}

// rexStatusTimeout bounds `rex server status`, which daemon status asks
// for: a missing or hung rex must not hold the command.
const rexStatusTimeout = 5 * time.Second

// RexServerStatus asks rex server status --json and reads it.
func RexServerStatus(ctx context.Context) (RexStatus, error) {
	var st RexStatus
	cctx, cancel := context.WithTimeout(ctx, rexStatusTimeout)
	defer cancel()
	out, err := exec.CommandContext(cctx, rexCommand(), "server", "status", "--json").Output()
	if err != nil {
		return st, err
	}
	var raw struct {
		Endpoint string `json:"endpoint"`
		PID      int    `json:"pid"`
		Version  string `json:"rex_version"`
	}
	if err := json.Unmarshal(out, &raw); err != nil {
		return st, err
	}
	st.Endpoint, st.PID, st.Version = raw.Endpoint, raw.PID, raw.Version
	st.Running = st.PID > 0
	return st, nil
}

// InstallRex runs `rex server install`, which sets up rex server as a
// service of the user's. It is idempotent. On Linux it needs no sudo; on
// Windows it uses --user, a sign-in entry, since the service needs an
// administrator's terminal.
func InstallRex(ctx context.Context) error {
	args := []string{"server", "install"}
	if runtime.GOOS == "windows" {
		args = append(args, "--user")
	}
	cmd := exec.CommandContext(ctx, rexCommand(), args...)
	return cmd.Run()
}

// UninstallRex runs `rex server uninstall`, which stops rex server and
// removes its service, ending its sessions.
func UninstallRex(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, rexCommand(), "server", "uninstall")
	return cmd.Run()
}

// rexReady reports whether rex server answers, within a short wait: the
// kerod unit's ExecStartPre uses it, so kerod starts after rex does.
func rexReady(ctx context.Context) bool {
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := RexServerStatus(ctx); err == nil {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// EnsureRex makes sure rex server runs as a service before kerod's does:
// installs it when missing, and waits for it to answer.
func EnsureRex(ctx context.Context) error {
	if !RexInstalled() {
		return errors.New("rex is not installed: install it with https://www.superlogical.com/rex/docs/linux/installation or the rex package")
	}
	st, err := RexServerStatus(ctx)
	if err == nil && st.Running {
		return nil
	}
	// Not running: install the service, which starts it.
	ictx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := InstallRex(ictx); err != nil {
		return err
	}
	if !rexReady(ctx) {
		return errors.New("rex server did not start")
	}
	return nil
}

// rexStatusText is how Status.Rex reads: the version and whether it runs,
// or that it is not installed, or "" when it could not be asked.
func rexStatusText() string {
	if rs, err := RexServerStatus(context.Background()); err == nil {
		if rs.Running {
			return rs.Version + " running"
		}
		return rs.Version + " not running"
	} else if !RexInstalled() {
		return "not installed"
	}
	return ""
}

