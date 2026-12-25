package messages

import "fmt"

// This file has the texts for what is no error of a package.

// DaemonDied is for a daemon that has ended while it was starting. The last line of
// its log may say why.
func DaemonDied(drive, last string) *Error {
	m := Message{
		Code: "daemon-died",
		Text: fmt.Sprintf("%q could not be mounted: ospacefsd has stopped while it was starting.", drive),
		Next: "Look for the reason in: ospacefs logs " + drive, Detail: last,
	}
	if last != "" {
		m.Text += " Its last message: " + last
	}
	return &Error{m}
}

// DaemonSilent is for a daemon that runs, but says nothing any more.
func DaemonSilent(drive string) *Error {
	return &Error{Message{
		Code: "daemon-silent",
		Text: fmt.Sprintf("The ospacefsd of %q is running but does not answer. It was not stopped by force, as it may be saving changes.", drive),
		Next: "Wait a few minutes. Then look at: ospacefs logs " + drive,
	}}
}

// StartTimeout is for a daemon that did not get ready. It was told to stop.
func StartTimeout(drive string, stopped bool) *Error {
	m := Message{
		Code: "start-timeout",
		Text: fmt.Sprintf("%q could not be mounted: ospacefsd did not get ready in time. It was stopped.", drive),
		Next: "Look for the reason in: ospacefs logs " + drive,
	}
	if !stopped {
		m.Text = fmt.Sprintf("%q could not be mounted: ospacefsd did not get ready in time. It was told to stop, but it is still running.", drive)
		m.Next = "Stop it with: ospacefs unmount " + drive
	}
	return &Error{m}
}
