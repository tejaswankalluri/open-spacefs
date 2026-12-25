package spaces

import (
	"context"
	"errors"
	"fmt"

	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Detect finds out what the drive is. It writes nothing. After an error, such as without
// a network, the Kind is Unknown: that the bucket did not answer does not mean that there
// is nothing.
//
// It takes one request for a drive of the new format that is in use, and a few otherwise.
func Detect(ctx context.Context, b store.Backend, state string, a localstate.Address) (Info, error) {
	info, err := look(ctx, b, a.Space)
	if err != nil {
		info = Info{Name: a.Space}
	}
	return combine(info, localstate.Dir(state, a)), err
}

func look(ctx context.Context, b store.Backend, space string) (Info, error) {
	info := Info{Name: space}
	root, err := metalog.LoadRoot(ctx, b, space)
	switch {
	case err == nil:
		info.Kind, info.LogID, info.Untouched = V3, root.LogID, maybe.No
		if root.Rev > 1 {
			return info, nil
		}
		if _, err := b.Stat(ctx, metalog.SegmentKey(space, 1)); !store.IsNotFound(err) {
			return info, err
		}
		info.Untouched = maybe.Yes
		info.HasOldFiles, err = hasOldFiles(ctx, b, space)
		return info, err
	case errors.Is(err, metalog.ErrUnsupported):
		info.Kind, info.Why = Newer, err
		return info, nil
	case errors.Is(err, metalog.ErrCorrupt):
		info.Kind, info.Why = Damaged, err
		return info, nil
	case !errors.Is(err, metalog.ErrNoLog):
		return info, err
	}

	// There is no ROOT.
	parts, err := b.ListAfter(ctx, metalog.Prefix(space), "", 1)
	if err != nil {
		return info, err
	}
	fenced, err := fence.Present(ctx, b, space)
	if err != nil {
		return info, err
	}
	if info.HasOldFiles, err = hasOldFiles(ctx, b, space); err != nil {
		return info, err
	}
	old := info.HasOldFiles == maybe.Yes
	switch {
	case len(parts) > 0:
		info.Kind, info.Why = Damaged, fmt.Errorf("there is %s, but no ROOT", parts[0].Key)
	case fenced && old:
		info.Kind = OldLocked
	case fenced:
		info.Kind = Begun
	case old:
		info.Kind = Old
	default:
		info.Kind = None
	}
	return info, nil
}

func hasOldFiles(ctx context.Context, b store.Backend, space string) (maybe.Bool, error) {
	switch old, err := fence.HasOldFiles(ctx, b, space); {
	case err != nil:
		return maybe.Unknown, err
	case old:
		return maybe.Yes, nil
	}
	return maybe.No, nil
}

// checkPrefix is where Create tries out the bucket. It is outside of all drives.
const checkPrefix = "ospacefs-check"

// Create makes a drive of the new format, and says what there is then: OldLocked if an old
// client was faster. Detect must have said None or Begun. It can be repeated, and two can
// do it at once: there is one drive in the end.
//
// The fence comes before ROOT, so at no time there is a drive that an old client would
// take for an empty one.
func Create(ctx context.Context, b store.Backend, space string) (Info, error) {
	info := Info{Name: space}
	if err := store.CheckConditionalWrites(ctx, b, checkPrefix); err != nil {
		return info, err
	}
	if err := fence.Write(ctx, b, space); err != nil {
		return info, err
	}
	var err error
	if info.HasOldFiles, err = hasOldFiles(ctx, b, space); err != nil {
		return info, err
	}
	if info.HasOldFiles != maybe.No {
		info.Kind = OldLocked
		return info, nil
	}
	root, err := metalog.CreateRoot(ctx, b, space)
	if err != nil {
		return info, err
	}
	info.Kind, info.LogID, info.Untouched = V3, root.LogID, maybe.Yes
	return info, nil
}
