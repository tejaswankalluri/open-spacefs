// Package maybe has values that nobody may know. Their zero value says so. A field
// that somebody forgot, or that another build does not send, is then never taken for
// "no" or "none", on which people decide what can be deleted.
package maybe

import (
	"encoding/json"
	"fmt"
	"strconv"
)

// Bool is Unknown, No or Yes. It has no method that gives a bool, so that each caller
// says what unknown means for it: b == maybe.No, or b != maybe.No.
type Bool int8

const (
	Unknown Bool = iota
	No
	Yes
)

// Is returns Yes or No.
func Is(b bool) Bool {
	if b {
		return Yes
	}
	return No
}

func (b Bool) String() string {
	switch b {
	case No:
		return "no"
	case Yes:
		return "yes"
	}
	return "unknown"
}

// Int is a number that is not negative, or unknown. In JSON that is null.
type Int struct {
	n     int64
	known bool
}

// Exactly returns a number that is known. A negative one is not.
func Exactly[N int | int64](n N) Int {
	if n < 0 {
		return Int{}
	}
	return Int{int64(n), true}
}

// Known returns the number, and whether there is one.
func (i Int) Known() (int64, bool) { return i.n, i.known }

// None reports whether it is known to be 0.
func (i Int) None() bool { return i.known && i.n == 0 }

func (i Int) String() string {
	if !i.known {
		return "unknown"
	}
	return strconv.FormatInt(i.n, 10)
}

func (i Int) MarshalJSON() ([]byte, error) {
	if !i.known {
		return []byte("null"), nil
	}
	return strconv.AppendInt(nil, i.n, 10), nil
}

func (i *Int) UnmarshalJSON(data []byte) error {
	var n *int64
	if err := json.Unmarshal(data, &n); err != nil {
		return fmt.Errorf("maybe: %w", err)
	}
	*i = Int{}
	if n != nil {
		*i = Exactly(*n)
	}
	return nil
}
