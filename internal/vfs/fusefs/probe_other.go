//go:build !linux

package fusefs

func refuseXattr(string) {}

func checksLateListings() bool { return false }

func refusePoll(string, string) error { return nil }
