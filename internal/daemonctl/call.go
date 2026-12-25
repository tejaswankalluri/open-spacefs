package daemonctl

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// ErrNoAnswer means that the daemon could not be asked, or that it stopped talking
// before the end. Nobody knows then how much of the call it has done.
var ErrNoAnswer = errors.New("daemonctl: the daemon does not answer")

// silence is how long the daemon may say nothing during a call.
var silence = control.Silence

// Call asks the daemon of a drive of the new format to do something, and waits for the
// end. What the daemon answers is put into result. If that is not nil, an end without
// an answer counts as ErrNoAnswer. An error that the daemon reports is a
// *messages.Error.
func (e *Entry) Call(ctx context.Context, req control.Request, progress func(control.Progress), result any) error {
	noAnswer := func(err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.Join(ErrNoAnswer, err)
	}
	if e.Socket == "" {
		return noAnswer(errors.New("it has no socket"))
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "unix", e.Socket)
	if err != nil {
		return noAnswer(err)
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	_ = conn.SetDeadline(time.Now().Add(silence))
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return noAnswer(err)
	}
	answered := result == nil
	for in := json.NewDecoder(conn); ; {
		_ = conn.SetReadDeadline(time.Now().Add(silence))
		var r control.Reply
		if err := in.Decode(&r); err != nil {
			return noAnswer(err)
		}
		if r.Error != nil {
			return &messages.Error{Message: *r.Error}
		}
		if r.Progress != nil && progress != nil {
			progress(*r.Progress)
		}
		if len(r.Result) > 0 && result != nil {
			if err := json.Unmarshal(r.Result, result); err != nil {
				return noAnswer(err)
			}
			answered = true
		}
		if r.End && !answered {
			return noAnswer(errors.New("it ended the call without a result"))
		}
		if r.End {
			return nil
		}
	}
}
