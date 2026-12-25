//go:build !linux

package fusefs

func refuseXattr(string) {}

func refusePoll(string, string) error { return nil }
