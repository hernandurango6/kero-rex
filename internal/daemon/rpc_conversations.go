package daemon

import (
	"encoding/json"
	"fmt"
	"time"

	"kero/internal/proto"
	"kero/internal/remote"
)

func init() {
	registerRPC("conversations", rpcConversations)
	registerRPC("conversation.resume", rpcConversationResume)
	registerRPC("conversation.forget", rpcConversationForget)
	registerRPC("conversation.archive", rpcConversationArchive)
	registerRPC("host.info", rpcHostInfo)
	registerRPC("clients", rpcClients)
	registerRPC("shutdown", rpcShutdown)
}

func rpcConversations(d *Daemon, _ *controlConn, _ json.RawMessage) (any, error) {
	return d.conversations(), nil
}

func rpcConversationResume(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ConversationParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.resumeConversation(p)
}

func rpcConversationForget(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ConversationParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	if !d.convs.forget(p.Agent, p.ID) {
		return nil, fmt.Errorf("no conversation %s of %s", p.ID, p.Agent)
	}
	d.changed()
	return true, nil
}

func rpcConversationArchive(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ConversationParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	if !d.convs.archive(p.Agent, p.ID, p.Archived) {
		return nil, fmt.Errorf("no conversation %s of %s", p.ID, p.Agent)
	}
	d.changed()
	return true, nil
}

func rpcHostInfo(_ *Daemon, _ *controlConn, _ json.RawMessage) (any, error) {
	return remote.LocalInfo(""), nil
}

func rpcClients(d *Daemon, _ *controlConn, _ json.RawMessage) (any, error) {
	return d.clientList(), nil
}

func rpcShutdown(d *Daemon, _ *controlConn, _ json.RawMessage) (any, error) {
	ids := d.beginShutdown()
	for _, id := range ids {
		d.removeSession(id)
	}
	d.saveSerialized(func() {
		d.saveState()
		// The conversations too, as a stop's and a restart's: one
		// remembered since the last snapshot would otherwise be left
		// out of conversations.json, and the next kerod's kero history
		// would not show it.
		d.saveConversations()
	})
	go func() {
		time.Sleep(100 * time.Millisecond)
		d.stop()
	}()
	return true, nil
}
