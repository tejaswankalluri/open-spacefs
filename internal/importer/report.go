package importer

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"
)

// Kind says what is wrong with something in the old drive.
type Kind string

// Problems: something is not in the new drive, or may not be what its owner
// expects. While there is one, the import is not finished; see Options.Accept.
const (
	// Unreadable: the manifest is listed but the store does not return it.
	Unreadable Kind = "unreadable manifest"
	// Damaged: the manifest is no valid JSON or contradicts itself.
	Damaged Kind = "damaged manifest"
	// Newer: the manifest has a field or value this build does not know.
	Newer Kind = "manifest of an unknown format"
	// WrongID: the manifest says it belongs to another file ID than its key.
	WrongID Kind = "manifest under a wrong key"
	// BadPath: the path is absolute or has empty, "." or ".." parts.
	BadPath Kind = "invalid path"
	// BadName: a name in the path is too long for storage v3, has a zero byte, or
	// is GuardName.
	BadName Kind = "name not possible in storage v3"
	// TooLarge: the manifest is larger than the import can take.
	TooLarge Kind = "file too large"
	// MissingBlock: the bucket lacks blocks of the file.
	MissingBlock Kind = "missing blocks"
	// WrongBlockSize: a block has not the size the manifest says.
	WrongBlockSize Kind = "blocks of a wrong size"
	// FileIsFolder: the path is also a folder with files in it. These are
	// imported, the file is not.
	FileIsFolder Kind = "file and folder of the same name"
	// SamePath: another manifest has the same path and is newer. That one is
	// imported, as it is the one the old client shows.
	SamePath Kind = "older file of the same path"
	// Leftover: an earlier run imported the file and it is no longer in the old
	// drive, or nobody can tell because some manifests cannot be read. It is kept.
	Leftover Kind = "only in the new drive"
	// InTheWay: a Leftover has the name of this file or folder.
	InTheWay Kind = "name taken by a leftover"
)

// Notices: worth knowing, but the file is imported and right.
const (
	// OtherSpace: the manifest names another space. Its blocks are in this one.
	OtherSpace Kind = "manifest names another space"
	// OddTime: the modification time is out of range and was limited.
	OddTime Kind = "modification time out of range"
	// Stray: an object beside the manifests that the old client ignores, too.
	Stray Kind = "unknown object"
	// Changed: the old drive changed while the import was reading it. The import
	// looked again.
	Changed Kind = "changed during the import"
)

// Problem is one finding.
type Problem struct {
	Kind   Kind
	Key    string // object key, if it is about one
	Path   string // in the drive, if known
	Detail string

	etag string
}

func (p Problem) String() string {
	s := string(p.Kind)
	if p.Path != "" {
		s += fmt.Sprintf(": %q", p.Path)
	}
	if p.Key != "" {
		s += " (" + p.Key + ")"
	}
	if p.Detail != "" {
		s += ": " + p.Detail
	}
	return s
}

// Requests counts what the bucket is billed for. On R2, class A are writes and
// listings (1 million a month are free) and class B are reads (10 million).
type Requests struct{ A, B int64 }

// Report is the result of an import, a dry run or a check.
type Report struct {
	Space  string
	DryRun bool
	// Finished says that the new drive is complete and may be used.
	Finished bool
	// Resumed says that an earlier import had begun.
	Resumed bool
	// Fenced says that FenceKey is in the old drive, which keeps old clients from
	// mounting it and from deleting blocks.
	Fenced bool

	Manifests int   // in the old drive, broken ones included
	Files     int   // that can be imported
	Folders   int   // that these need
	Blocks    int   // different ones
	Bytes     int64 // of all files; a block used twice counts twice

	// What was done, or for a dry run what would have to be done.
	Created, Updated, Removed int

	Problems []Problem
	Notices  []Problem

	Rounds   int      // how often the old drive was read
	Used     Requests // by this call, not counting repeated ones
	Estimate Requests // dry run only: for the import
	Elapsed  time.Duration
}

// ProblemsID stands for exactly the present Problems, see Options.Accept. It is
// empty if there are none.
func (r *Report) ProblemsID() string {
	if len(r.Problems) == 0 {
		return ""
	}
	h := sha256.New()
	for _, p := range r.Problems {
		fmt.Fprintf(h, "%q %q %q %q\n", p.Kind, p.Key, p.Path, p.etag)
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

func sortProblems(ps []Problem) {
	slices.SortFunc(ps, func(a, b Problem) int {
		return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(a.Key, b.Key), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Detail, b.Detail))
	})
}

// Progress tells how far a call is. Total is 0 if it is not known.
type Progress struct {
	Phase       string // "list", "read", "check", "write" or "confirm"
	Done, Total int
}
