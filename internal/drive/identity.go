package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// ErrOtherDrive means that the space was deleted and made again. The local state,
// with changes that may not be uploaded, belongs to the old one.
var ErrOtherDrive = errors.New("drive: this is a different drive with the same name")

// ErrNotAdmitted wraps what Config.Admit has returned.
var ErrNotAdmitted = errors.New("drive: must not be used")

// admit asks Config.Admit. Whatever it returns, nothing is sent; the question is only
// whether the drive can be read and written until it is asked again.
func (d *Drive) admit(ctx context.Context, e *engine) error {
	ctx, cancel := context.WithTimeout(ctx, d.cfg.AdmitLimit)
	defer cancel()
	err := d.cfg.Admit(ctx, e.ns)
	if err == nil {
		return nil
	}
	var ne net.Error
	var file *fs.PathError // a syscall.Errno is a net.Error too
	if ctx.Err() != nil || store.IsTransient(err) || errors.As(err, &ne) && !errors.As(err, &file) {
		return fmt.Errorf("drive: could not ask whether this drive may be used: %v", err)
	}
	return fmt.Errorf("%w: %w", ErrNotAdmitted, err)
}

// offline asks whether the drive may be used although Config.Admit has not agreed.
func (d *Drive) offline(ctx context.Context, e *engine) error {
	if d.cfg.Offline == nil {
		if err := d.halted(); err != nil { // it is not the network
			return fmt.Errorf("%w: %w", ErrNotAdmitted, err)
		}
		return fmt.Errorf("%w: This drive cannot be mounted without a network.", ErrNotAdmitted)
	}
	pos, err := e.db.Position(ctx)
	if err == nil {
		err = d.cfg.Offline(pos.LogID)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrNotAdmitted, err)
	}
	return nil
}

// idFile says of which log Config.Dir is, so above all to which one the changes in
// the write log belong. The namespace knows it too, but can get lost.
const idFile = "log-id"

func (d *Drive) loadID() error {
	b, err := os.ReadFile(filepath.Join(d.cfg.Dir, idFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		err = d.logID.UnmarshalText([]byte(strings.TrimSpace(string(b))))
	}
	if err != nil {
		return fmt.Errorf("drive: read %s: %w", idFile, err)
	}
	return nil
}

// sameDrive compares id with the log of the local state, if that is of one.
func (d *Drive) sameDrive(id metalog.ID) error {
	d.mu.Lock()
	have := d.logID
	d.mu.Unlock()
	if id != have && !have.IsZero() {
		return fmt.Errorf("%w: the space has log %s, the local state is of %s", ErrOtherDrive, id, have)
	}
	return nil
}

// noteID says that the local state is of the log id from now on.
func (d *Drive) noteID(id metalog.ID) error {
	if err := d.sameDrive(id); err != nil {
		return err
	}
	d.mu.Lock()
	have := d.logID
	d.mu.Unlock()
	if id == have {
		return nil
	}
	if err := writeFile(filepath.Join(d.cfg.Dir, idFile), id.String()+"\n"); err != nil {
		return err
	}
	d.mu.Lock()
	d.logID = id
	d.mu.Unlock()
	return nil
}

// checkRoot reads ROOT and says whether this build may work with it, and whether it
// is still the same drive.
func (d *Drive) checkRoot(ctx context.Context) error {
	r, err := metalog.LoadRoot(ctx, d.cfg.Backend, d.cfg.Space)
	if err != nil {
		return err
	}
	return d.sameDrive(r.LogID)
}

// judge is Classify, but before it says Rebuild it looks at ROOT. If the space is
// another one now, or was changed by a newer build, then there is nothing wrong with
// the local state, and it must not be given up. If ROOT cannot be read it is too
// early for that as well, and the answer is Reopen.
func (d *Drive) judge(ctx context.Context, err error) (Action, error) {
	act := Classify(err)
	if act != Rebuild {
		return act, err
	}
	rerr := d.checkRoot(ctx)
	if rerr == nil {
		return Rebuild, err
	}
	if Classify(rerr) == Stop {
		return Stop, fmt.Errorf("%w (before that: %v)", rerr, err)
	}
	return Reopen, fmt.Errorf("root cannot be read: %w (before that: %v)", rerr, err)
}

// isNewer reports whether err says that a newer build was here.
func isNewer(err error) bool {
	return errors.Is(err, metalog.ErrUnsupported) || errors.Is(err, checkpoint.ErrUnsupported)
}

// notOurs reports whether err says that the space is not, or not any more, one that
// this drive may write to.
func notOurs(err error) bool {
	return isNewer(err) || errors.Is(err, ErrOtherDrive) || errors.Is(err, ErrNotAdmitted) || errors.Is(err, metalog.ErrNoLog)
}

// harmless are the reasons for a halt that do not keep anything from being sent: the
// space is ours, and only something in it is damaged. Commits find that again.
var harmless = []error{metalog.ErrCorrupt, checkpoint.ErrCorrupt, checkpoint.ErrGone}

// held reports whether nothing may be sent to the store while the drive is halted
// because of err. That is so for every reason that is not known to be harmless.
func held(err error) bool {
	if err == nil {
		return false
	}
	for _, h := range harmless {
		if errors.Is(err, h) {
			return notOurs(err)
		}
	}
	return true
}

// problem describes err for the user. pending is -1 if it is not known.
func (d *Drive) problem(err error, pending int) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrNotAdmitted): // the text is that of the caller
		return strings.TrimPrefix(err.Error(), ErrNotAdmitted.Error()+": ")
	case isNewer(err):
		s := "This drive was changed by a newer version of ospacefs. Update it on this computer. "
		switch pending {
		case -1:
			return s + "Changes that were not uploaded yet are kept in " + d.cfg.Dir + "."
		case 1:
			return s + "1 change is saved here and not uploaded yet."
		}
		return s + fmt.Sprintf("%d changes are saved here and not uploaded yet.", pending)
	case errors.Is(err, ErrOtherDrive), errors.Is(err, metalog.ErrNoLog):
		s := "This is a different drive with the same name. "
		if !errors.Is(err, ErrOtherDrive) {
			s = "This drive is not in the storage any more. "
		}
		switch pending {
		case -1:
			return s + "Changes that were not uploaded are kept in " + d.cfg.Dir + "."
		case 1:
			return s + "1 change that was not uploaded is kept in " + d.cfg.Dir + "."
		}
		return s + fmt.Sprintf("%d changes that were not uploaded are kept in %s.", pending, d.cfg.Dir)
	}
	return err.Error()
}

// StartError is returned by Open if the drive cannot be used. Its text is for the
// user.
type StartError struct {
	Text string
	Err  error
}

func (e *StartError) Error() string { return e.Text }
func (e *StartError) Unwrap() error { return e.Err }

// gate is the store as ingest gets it: nothing is written while the drive is held.
// Before connect has let the engine in, writing waits. The packs that wait are those
// that ingest would have in memory anyway, as it has only so many builders.
type gate struct {
	store.Backend
	d *Drive
	e *engine
}

func (g gate) open(ctx context.Context) error {
	for {
		if err := g.d.halted(); held(err) {
			return err
		}
		select {
		case <-g.e.open:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second): // it may be held by now
		}
	}
}

func (g gate) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := g.open(ctx); err != nil {
		return err
	}
	return g.Backend.Put(ctx, key, r, size)
}

func (g gate) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	if err := g.open(ctx); err != nil {
		return "", err
	}
	return g.Backend.PutIfAbsent(ctx, key, body)
}
