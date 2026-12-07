//go:build windows

package rexconn

import "syscall"

// ghosttyOpen and ghosttySym open libghostty-vt and find a symbol in
// it: LoadLibrary and GetProcAddress, as purego has no dlopen on
// Windows (mygo's terminal plugin does the same).
func ghosttyOpen(path string) (uintptr, error) {
	h, err := syscall.LoadLibrary(path)
	return uintptr(h), err
}

func ghosttySym(h uintptr, name string) (uintptr, error) {
	return syscall.GetProcAddress(syscall.Handle(h), name)
}
