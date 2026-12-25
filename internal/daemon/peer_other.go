//go:build !linux

package daemon

import (
	"errors"
	"net"
)

func peer(net.Conn) (uid int, err error) { return -1, errors.New("not known on this system") }

func programsAt(string) []string { return nil }
