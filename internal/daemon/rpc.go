package daemon

import (
	"encoding/json"
	"fmt"
)

// rpcHandler runs one control method. Params is the request's params,
// already the raw JSON the client sent; the handler decodes what it
// needs. c is the connection the call came on, for the methods that
// answer or wait on it (subscribe, wait, browse).
type rpcHandler func(d *Daemon, c *controlConn, raw json.RawMessage) (any, error)

// rpcMethods is the registry of control methods, filled by init() in the
// rpc_*.go files. A method a file owns is registered there, so that two
// workers adding methods never edit the same table.
var rpcMethods = map[string]rpcHandler{}

// registerRPC adds a control method. It panics on a duplicate: two
// handlers for one method is a bug to catch at start, not a coin toss.
func registerRPC(method string, h rpcHandler) {
	if _, dup := rpcMethods[method]; dup {
		panic("rpc: duplicate method " + method)
	}
	rpcMethods[method] = h
}

// decodeParams unmarshals a request's params into v, tolerating none.
func decodeParams(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, v)
}

// findPane resolves a pane reference — a pane id, a unique prefix of
// one, or a session's focused pane — to the pane, or an error naming
// what was asked for.
func findPane(d *Daemon, ref string) (*pane, error) {
	if p := d.findPane(ref); p != nil {
		return p, nil
	}
	return nil, fmt.Errorf("no session or pane %q", ref)
}

// call runs a control method. Methods taking a pane take a session too,
// for its focused pane.
func (d *Daemon) call(c *controlConn, method string, raw json.RawMessage) (any, error) {
	h, ok := rpcMethods[method]
	if !ok {
		return nil, fmt.Errorf("unknown method %q", method)
	}
	return h(d, c, raw)
}

// state is the "state" method: the whole snapshot the subscribers see.
func rpcState(d *Daemon, _ *controlConn, _ json.RawMessage) (any, error) {
	return d.state(), nil
}
