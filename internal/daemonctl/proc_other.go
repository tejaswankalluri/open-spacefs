//go:build !linux && !darwin

package daemonctl

import "errors"

func systemProcStart(int) (string, error)   { return "", errors.ErrUnsupported }
func systemProcCommand(int) (string, error) { return "", errors.ErrUnsupported }

func systemProcKilled(int) bool { return false }
