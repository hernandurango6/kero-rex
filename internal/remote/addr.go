// Package remote connects Kero to kerod on another machine: an Addr names
// the host and how to reach it, Dial opens one connection that carries
// every stream a client needs (proto.MuxHello), and Server answers one,
// for `kero __bridge` and kerod's network listeners.
//
// The transport to the host is the same proto it always was: a yamux
// session over the byte stream Dial opens. What rex changes is the host
// side: kerod there is the thin compatibility layer that speaks proto to
// clients and rex's API to its sessions. An address therefore names the
// kerod's socket or listener, reached over ssh, wsl, http(s) or rex's own
// endpoints; rex://, rex+unix:// and rex+tcp:// are the forms for a host
// whose kerod listens where rex server install put it.
//
// Ways to reach a host:
//
//   - ssh://[user@]host[:port], or just [user@]host: OpenSSH runs `kero
//     __bridge` on the host, with the user's ~/.ssh/config, keys and
//     agent, and nothing to set up there but Kero itself.
//   - rex://[user@]host[:port][/path/to/kerod.sock]: the thin kerod's
//     socket on a host that runs rex server, forwarded over SSH; no
//     `kero __bridge` needed, as the socket is the service's.
//   - wsl://[distro]: Kero in a WSL distribution of this Windows machine,
//     through wsl.exe, as SSH would.
//   - http://host:port and https://host[:port]: one of kerod's network
//     listeners, which Tailscale tells the caller of (see package
//     daemon).
//   - rex+unix:///path/to/kerod.sock and rex+tcp://host:port: the thin
//     kerod's socket or listener directly, for a host on this machine or
//     one already forwarded.
package remote

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// DefaultPort is the port kerod's tailnet listener takes when it names
// none, as a development build's does not (ListenPort), and an http://
// address without one.
const DefaultPort = "7373"

// Addr is how to reach a host.
type Addr struct {
	Scheme string // "ssh", "wsl", "http", "https", "rex", "rex+unix" or "rex+tcp"
	User   string // ssh's, and rex's over ssh
	Host   string // the host, or for wsl the distribution, "" its default
	Port   string
	// Path is the thin kerod's socket on the host for rex over ssh, and
	// the socket's path for rex+unix.
	Path string
	// Kero is the kero executable on the host, for ssh and wsl, when it is
	// not where the bridge looks (BridgeLocations).
	Kero string
}

// ParseAddr reads an address: a URL of a scheme above, or an SSH
// destination, [user@]host[:port], as ssh(1) takes it, an alias of
// ~/.ssh/config too.
func ParseAddr(s string) (Addr, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Addr{}, errors.New("no address")
	}
	if strings.ContainsFunc(s, func(r rune) bool { return r <= ' ' || r == 0x7f }) {
		return Addr{}, fmt.Errorf("%q: an address has no spaces", s)
	}
	raw := s
	if !strings.Contains(s, "://") {
		s = "ssh://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return Addr{}, fmt.Errorf("%q is not an address: %v", raw, err)
	}
	a := Addr{Scheme: strings.ToLower(u.Scheme), Host: u.Hostname(), Port: u.Port(), Path: u.Path}
	if u.User != nil {
		a.User = u.User.Username()
		if _, has := u.User.Password(); has {
			return Addr{}, fmt.Errorf("%q: Kero takes no password in an address", raw)
		}
	}
	a.Kero = u.Query().Get("kero")
	switch a.Scheme {
	case "ssh":
		if a.Host == "" {
			return Addr{}, fmt.Errorf("%q names no host", raw)
		}
		if a.Path != "" && a.Path != "/" {
			// ssh://host/path is rex's own form: the thin kerod's socket
			// there, on a host that runs rex server.
			a.Scheme = "rex"
		} else {
			a.Path = ""
		}
	case "wsl":
		a.Port, a.User, a.Path = "", "", ""
	case "http", "https":
		if a.Host == "" {
			return Addr{}, fmt.Errorf("%q names no host", raw)
		}
		if a.Kero != "" {
			return Addr{}, fmt.Errorf("%q: kero= is for ssh:// and wsl:// addresses", raw)
		}
	case "rex":
		if a.Host == "" {
			return Addr{}, fmt.Errorf("%q names no host", raw)
		}
		if a.Path != "" && a.Path != "/" && !strings.HasPrefix(a.Path, "/") {
			return Addr{}, fmt.Errorf("%q: a socket path starts with /", raw)
		}
	case "rex+unix":
		if a.Host != "" || a.Port != "" || a.Path == "" || a.Path == "/" {
			return Addr{}, fmt.Errorf("%q: rex+unix:// is the path of a rex server's socket, as rex+unix:///run/user/1000/rex/server.sock", raw)
		}
		a.Host, a.Port = "", ""
	case "rex+tcp":
		if a.Host == "" {
			return Addr{}, fmt.Errorf("%q names no host", raw)
		}
		if a.Path != "" && a.Path != "/" {
			return Addr{}, fmt.Errorf("%q: a rex+tcp address has no path", raw)
		}
		a.Path = ""
	default:
		return Addr{}, fmt.Errorf("%q: Kero reaches hosts over ssh://, wsl://, http://, https:// or rex://", raw)
	}
	if u.Path != "" && a.Scheme != "rex" && a.Scheme != "rex+unix" && u.Path != "/" {
		return Addr{}, fmt.Errorf("%q: an address has no path", raw)
	}
	// Names of hosts and users as DNS and accounts have them, which no
	// shell, and no ssh_config's %h or %r in a ProxyCommand, reads as
	// anything else; nothing ssh(1) would take for one of its options.
	if a.Host != "" && net.ParseIP(a.Host) == nil && !plainName(a.Host, "._-") || strings.HasPrefix(a.Host, "-") {
		return Addr{}, fmt.Errorf("%q: a host is a name of letters, digits, dots and dashes, or an IP address", raw)
	}
	if a.User != "" && (!plainName(a.User, "._+-") || strings.HasPrefix(a.User, "-")) {
		return Addr{}, fmt.Errorf("%q: a user is a name of letters, digits, dots and dashes", raw)
	}
	if a.Kero != "" && !absPath(a.Kero) {
		return Addr{}, fmt.Errorf("%q: kero= is an absolute path of letters, digits, dots, dashes and slashes, as /opt/kero/kero or C:/kero/kero.exe", raw)
	}
	if a.Port != "" {
		// A port is a number of a port: ssh and a URL say "bad port" for
		// anything else, later and less clearly.
		n, err := strconv.Atoi(a.Port)
		if err != nil || n < 1 || n > 65535 {
			return Addr{}, fmt.Errorf("%q: a port is 1 to 65535", raw)
		}
	}
	return a, nil
}

// String writes the address as ParseAddr reads it: an SSH destination
// without its scheme.
func (a Addr) String() string {
	var b strings.Builder
	switch a.Scheme {
	case "ssh":
		// bare, as an SSH destination
	case "wsl":
		b.WriteString("wsl://")
	case "rex":
		b.WriteString("rex://")
	case "rex+unix":
		b.WriteString("rex+unix://")
	default:
		b.WriteString(a.Scheme + "://")
	}
	if a.User != "" {
		b.WriteString(url.User(a.User).String() + "@")
	}
	host := a.Host
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	b.WriteString(host)
	if a.Port != "" {
		b.WriteString(":" + a.Port)
	}
	if a.Path != "" && a.Path != "/" {
		b.WriteString(a.Path)
	}
	if a.Kero != "" {
		b.WriteString("?kero=" + url.QueryEscape(a.Kero))
	}
	return b.String()
}

// Bridged tells an address whose host runs `kero __bridge` for the
// client: ssh and wsl.
func (a Addr) Bridged() bool { return a.Scheme == "ssh" || a.Scheme == "wsl" }

// Rex tells an address for a host that runs rex server: rex, rex+unix
// and rex+tcp name the thin kerod's socket or listener there, which rex
// server install sets up beside rex. ssh and wsl try the bridge first.
func (a Addr) Rex() bool { return a.Scheme == "rex" || a.Scheme == "rex+unix" || a.Scheme == "rex+tcp" }

// hostPort is where an http(s) address connects.
func (a Addr) hostPort() string {
	port := a.Port
	if port == "" {
		port = DefaultPort
		if a.Scheme == "https" {
			port = "443"
		}
	}
	return net.JoinHostPort(a.Host, port)
}

// Label is a short name for the host, as a new host takes by default: the
// host's first label, the distribution for WSL.
func (a Addr) Label() string {
	h := a.Host
	if a.Scheme == "wsl" && h == "" {
		return "wsl"
	}
	if net.ParseIP(h) == nil {
		h, _, _ = strings.Cut(h, ".")
	}
	return h
}

// ValidName reports whether a name may name a saved host: letters,
// digits, dots, dashes and underscores, from a letter or digit; "local"
// stands for this machine.
func ValidName(name string) bool {
	if name == "" || len(name) > 64 || strings.EqualFold(name, "local") {
		return false
	}
	for i, r := range name {
		ok := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9'
		if i > 0 {
			ok = ok || r == '.' || r == '-' || r == '_'
		}
		if !ok {
			return false
		}
	}
	return true
}

// plainName reports whether s holds only ASCII letters, digits and the
// characters of extra.
func plainName(s, extra string) bool {
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune(extra, r)) {
			return false
		}
	}
	return true
}

// absPath reports whether p is a path kero= takes: absolute, of Unix, or
// of Windows with forward slashes, as C:/kero/kero.exe, of characters no
// shell, sh, cmd or PowerShell, reads as anything else.
func absPath(p string) bool {
	rest := p
	if len(p) > 3 && p[1] == ':' && p[2] == '/' && ('A' <= p[0] && p[0] <= 'Z' || 'a' <= p[0] && p[0] <= 'z') {
		rest = p[2:]
	}
	return strings.HasPrefix(rest, "/") && plainName(rest, "._+-/")
}
