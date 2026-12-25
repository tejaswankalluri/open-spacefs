package maybe

import (
	"encoding/json"
	"testing"
)

func TestZeroIsUnknown(t *testing.T) {
	var b Bool
	var i Int
	if _, ok := i.Known(); b != Unknown || ok || i.None() || b.String() != "unknown" || i.String() != "unknown" {
		t.Errorf("%v, %v", b, i)
	}
}

func TestInt(t *testing.T) {
	for _, c := range []struct {
		in, out string
		none    bool
	}{
		{`{}`, `{"n":null}`, false},
		{`{"n":null}`, `{"n":null}`, false},
		{`{"n":-1}`, `{"n":null}`, false},
		{`{"n":0}`, `{"n":0}`, true},
		{`{"n":12}`, `{"n":12}`, false},
	} {
		v := struct {
			N Int `json:"n"`
		}{}
		if err := json.Unmarshal([]byte(c.in), &v); err != nil {
			t.Fatal(err)
		}
		if out, err := json.Marshal(v); err != nil || string(out) != c.out || v.N.None() != c.none {
			t.Errorf("%s: %s, none %v, %v", c.in, out, v.N.None(), err)
		}
	}
	i := Exactly(5)
	if err := json.Unmarshal([]byte(`"5"`), &i); err == nil {
		t.Error("a text was read as a number")
	}
}
