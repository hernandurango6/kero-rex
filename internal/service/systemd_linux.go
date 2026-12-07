package service

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strings"
)

// file is the unit, of the user's systemd: $XDG_CONFIG_HOME/systemd/user.
func file() string {
	base := os.Getenv("XDG_CONFIG_HOME")
	if base == "" {
		home, _ := os.UserHomeDir()
		base = filepath.Join(home, ".config")
	}
	return filepath.Join(base, "systemd", "user", Name()+".service")
}

// unit is the unit that runs exe's kerod. It starts kerod again whenever
// it ends, as after the restart an update asks for (host.restart). It
// depends on rex server, which the thin kerod delegates its sessions to:
// rex.socket is wanted so rex starts on first use, and rex.service is
// after it, so kerod starts once rex answers.
func unit(exe string) string {
	return fmt.Sprintf(`# Kero's daemon, which runs the sessions: written by kero daemon install-service.
[Unit]
Description=Kero sessions (kerod)
Documentation=https://github.com/hernandurango6/kero-rex/blob/main/docs/remote.md
After=rex.service rex.socket
Wants=rex.socket

[Service]
Type=simple
ExecStart=%s daemon serve
Environment=KERO_SERVICE=1
Restart=always
RestartSec=2
# kerod saves its sessions as it stops, to start them again
# (restore-sessions); their programs end with it.
KillMode=mixed
TimeoutStopSec=15

[Install]
WantedBy=default.target
`, systemdQuote(exe))
}

// systemdQuote quotes a path for ExecStart.
func systemdQuote(s string) string {
	if !strings.ContainsAny(s, " \t\"'\\%$") {
		return s
	}
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`, `$`, `$$`)
	return `"` + r.Replace(s) + `"`
}

func systemctl(args ...string) (string, error) {
	out, err := exec.Command("systemctl", append([]string{"--user"}, args...)...).CombinedOutput()
	s := strings.TrimSpace(string(out))
	if err != nil && s != "" {
		return s, fmt.Errorf("systemctl --user %s: %s", strings.Join(args, " "), s)
	}
	return s, err
}

// Install writes the unit for exe, enables it and starts it. A kerod
// already running, which the app or a bridge started, is stopped first
// (stop): the service's starts its sessions again. Rex server is set up
// first, since the thin kerod delegates its sessions to it.
func Install(exe string, stop func() error) error {
	if _, err := exec.LookPath("systemctl"); err != nil {
		return ErrUnsupported
	}
	if _, err := systemctl("show-environment"); err != nil {
		return fmt.Errorf("no systemd user session to run kerod in: %w", err)
	}
	// rex server install sets up rex as a service of the user's; it needs
	// no sudo. If rex is missing or its install fails, kerod's unit still
	// goes in: rex may be installed another way, and a missing rex is the
	// user's to fix, said in the status.
	if err := EnsureRex(context.Background()); err != nil {
		// Not fatal: kerod's unit depends on rex, and systemd starts it
		// when rex does. The error is logged by the caller's status.
		_ = err
	}
	if err := os.MkdirAll(filepath.Dir(file()), 0o755); err != nil {
		return err
	}
	// The unit that was there is kept: a failed install does not take
	// away a service that worked. A unit that is not there is none;
	// one that cannot be read is not known to be none, and an install
	// that fails would remove it as though none had been.
	old, err := os.ReadFile(file())
	hadOld := err == nil
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.WriteFile(file(), []byte(unit(exe)), 0o644); err != nil {
		return err
	}
	// A unit that does not run is none: Installed would tell otherwise.
	undo := func(err error) error {
		if !hadOld {
			systemctl("disable", Name()+".service")
			os.Remove(file())
		} else {
			os.WriteFile(file(), old, 0o644)
			systemctl("enable", Name()+".service")
		}
		systemctl("daemon-reload")
		return err
	}
	if _, err := systemctl("daemon-reload"); err != nil {
		return undo(err)
	}
	if _, err := systemctl("enable", Name()+".service"); err != nil {
		return undo(err)
	}
	if stop != nil {
		// A daemon that did not stop keeps running, and the service
		// cannot take its place: the install did not work, and says so.
		if err := stop(); err != nil {
			return undo(err)
		}
	}
	if _, err := systemctl("restart", Name()+".service"); err != nil {
		return undo(err)
	}
	return nil
}

// EnableLinger keeps the user's services running while they are logged
// out, and starts them with the machine: what a server needs.
func EnableLinger() error {
	u, err := user.Current()
	if err != nil {
		return err
	}
	if lingering(u.Username) {
		return nil
	}
	out, err := exec.Command("loginctl", "enable-linger", u.Username).CombinedOutput()
	if err != nil {
		return lingerError(u.Username, out)
	}
	return nil
}

// lingerError says what loginctl said, and for a user that is not root
// how an administrator runs it: root needs none.
func lingerError(name string, out []byte) error {
	err := fmt.Errorf("loginctl enable-linger %s: %s", name, strings.TrimSpace(string(out)))
	if os.Geteuid() == 0 {
		return err
	}
	return fmt.Errorf("%w (an administrator can run it: sudo loginctl enable-linger %s)", err, name)
}

func lingering(name string) bool {
	_, err := os.Stat(filepath.Join("/var/lib/systemd/linger", name))
	return err == nil
}

// Uninstall stops and removes the service. A systemd that did not stop
// it keeps the service registered: the unit stays, and the error says
// what happened — a service that is there and says it is not is one the
// user cannot get rid of.
func Uninstall() error {
	// A unit that is not there is none; one that is there but cannot be
	// read is not known to be none — the install's rule, the other side
	// of it: an uninstall that cannot read the unit reports a service
	// gone that systemd still has registered.
	if _, err := os.Stat(file()); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if _, err := systemctl("disable", "--now", Name()+".service"); err != nil {
		return err
	}
	if err := os.Remove(file()); err != nil {
		return err
	}
	if _, err := systemctl("daemon-reload"); err != nil {
		return fmt.Errorf("systemd did not take the unit's removal: %w", err)
	}
	return nil
}

// Start starts the service.
func Start() error {
	_, err := systemctl("start", Name()+".service")
	return err
}

// Restart restarts the service: kerod saves its sessions and starts them
// again.
func Restart() error {
	_, err := systemctl("restart", Name()+".service")
	return err
}

// Get tells how the service stands.
func Get() Status {
	st := Status{File: file(), Installed: Installed()}
	if u, err := user.Current(); err == nil {
		st.Linger = lingering(u.Username)
	}
	// rex server's own status: the sessions' engine kerod delegates to,
	// asked whether or not kerod runs as a service.
	st.Rex = rexStatusText()
	if !st.Installed {
		return st
	}
	out, _ := systemctl("is-active", Name()+".service")
	st.Detail = out
	st.Running = out == "active"
	return st
}

// Stop stops the service, until it is started again.
func Stop() error {
	_, err := systemctl("stop", Name()+".service")
	return err
}
