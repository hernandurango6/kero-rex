package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"kero/internal/proto"
)

func init() {
	registerRPC("worktree.check", rpcWorktreeCheck)
	registerRPC("project.create", rpcProjectCreate)
	registerRPC("project.rename", rpcProjectRename)
	registerRPC("project.move", rpcProjectMove)
	registerRPC("project.close", rpcProjectClose)
	registerRPC("git.changes", rpcGitChanges)
	registerRPC("git.file", rpcGitFile)
	registerRPC("git.diff", rpcGitDiff)
	registerRPC("git.revert", rpcGitRevert)
	registerRPC("fs.list", rpcFSList)
	registerRPC("fs.stat", rpcFSStat)
	registerRPC("fs.read", rpcFSRead)
	registerRPC("fs.create", rpcFSCreate)
	registerRPC("fs.rename", rpcFSRename)
	registerRPC("fs.delete", rpcFSDelete)
	registerRPC("fs.write", rpcFSWrite)
	registerRPC("paste.file", rpcPasteFile)
}

func rpcWorktreeCheck(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.IDParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.checkWorktree(p.ID)
}

func rpcProjectCreate(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ProjectParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	dir, err := d.cleanDir(p.Dir)
	if err != nil {
		return nil, err
	}
	var info os.FileInfo
	if dir != "" {
		// Opening "." checks read and search access without changing the working directory.
		f, err := os.OpenInRoot(dir, ".")
		if err != nil {
			return nil, err
		}
		info, err = f.Stat()
		closeErr := f.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if err := checkProjectDir(dir); err != nil {
			return nil, err
		}
	}
	name := strings.TrimSpace(p.Name)
	if name == "" && dir != "" {
		name = filepath.Base(dir)
	}
	if name == "" {
		return nil, errors.New("a project needs a name or a directory")
	}
	for {
		d.mu.Lock()
		projects := slices.Clone(d.projects)
		d.mu.Unlock()
		var existing proto.Project
		for _, pr := range projects {
			if dir == "" || pr.Dir == "" {
				continue
			}
			if pr.Dir == dir {
				existing = pr
				break
			}
			if old, err := os.Stat(pr.Dir); err == nil && os.SameFile(info, old) {
				existing = pr
				break
			}
		}
		d.mu.Lock()
		// Filesystem probes can block on a share; retry if projects changed meanwhile.
		if !slices.Equal(projects, d.projects) {
			d.mu.Unlock()
			continue
		}
		if existing.ID != "" {
			d.mu.Unlock()
			return existing, nil
		}
		pr := proto.Project{ID: newID(), Name: name, Dir: dir}
		d.projects = append(d.projects, pr)
		d.mu.Unlock()
		d.changed()
		return pr, nil
	}
}

func rpcProjectRename(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ProjectParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	name := strings.TrimSpace(p.Name)
	if name == "" {
		return nil, errors.New("a project needs a name")
	}
	d.mu.Lock()
	found := false
	for i := range d.projects {
		if d.projects[i].ID == p.ID {
			d.projects[i].Name = name
			found = true
		}
	}
	d.mu.Unlock()
	if !found {
		return nil, fmt.Errorf("no project %q", p.ID)
	}
	d.changed()
	return true, nil
}

func rpcProjectMove(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.MoveProjectParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	i := slices.IndexFunc(d.projects, func(pr proto.Project) bool { return pr.ID == p.ID })
	if i >= 0 {
		pr := d.projects[i]
		d.projects = slices.Delete(d.projects, i, i+1)
		j := max(0, min(p.Index, len(d.projects)))
		d.projects = slices.Insert(d.projects, j, pr)
	}
	d.mu.Unlock()
	if i < 0 {
		return nil, fmt.Errorf("no project %q", p.ID)
	}
	d.changed()
	return true, nil
}

func rpcProjectClose(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.IDParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	var ids []string
	for _, s := range d.sessions {
		if s.project == p.ID {
			ids = append(ids, s.id)
		}
	}
	d.projects = slices.DeleteFunc(d.projects, func(pr proto.Project) bool { return pr.ID == p.ID })
	d.mu.Unlock()
	for _, id := range ids {
		d.removeSession(id)
	}
	d.changed()
	return true, nil
}

func rpcGitChanges(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.GitParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.gitChanges(p)
}

func rpcGitFile(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.GitParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.gitText(p)
}

func rpcGitDiff(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.GitParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.gitPatch(p)
}

func rpcGitRevert(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.GitWriteParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.gitRevert(p)
}

func rpcFSList(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FSListParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return fsList(p)
}

func rpcFSStat(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FSStatParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return fsStat(p)
}

func rpcFSRead(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FSReadParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return fsRead(p)
}

func rpcFSCreate(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FSCreateParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return true, d.fsCreate(p)
}

func rpcFSRename(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FSRenameParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return true, d.fsRename(p)
}

func rpcFSDelete(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FSDeleteParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return true, d.fsDelete(p)
}

func rpcFSWrite(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FSWriteParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.fsWrite(p)
}

func rpcPasteFile(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.PasteFileParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return pasteFile(p)
}
