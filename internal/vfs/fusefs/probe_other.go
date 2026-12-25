//go:build !linux

package fusefs

func refuseXattr(string) {}

const writesHavePid = false // not known

func checksLateListings() bool { return false }

func refusePoll(string, string) error { return nil }
