//go:build linux

package rexconn

import "github.com/ebitengine/purego"

// ghosttyOpen and ghosttySym open libghostty-vt and find a symbol in
// it, as purego's dlopen/dlsym do on Unix.
func ghosttyOpen(path string) (uintptr, error) {
	return purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
}

func ghosttySym(h uintptr, name string) (uintptr, error) {
	return purego.Dlsym(h, name)
}
