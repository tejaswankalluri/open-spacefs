//go:build !linux

package vfs

func syncfs(string) error { return nil }
