package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestReadRequest(t *testing.T) {
	for text, want := range map[string]Request{
		`{"call":"status"}`:                      {Call: CallStatus},
		`{"call":"sync"}`:                        {Call: CallSync, Wait: DefaultWait},
		`{"call":"stop","wait":1000000000}`:      {Call: CallStop, Wait: time.Second},
		`{"call":"discard","ids":["1f3a","2"]}`:  {Call: CallDiscard, IDs: []string{"1f3a", "2"}},
		`{"call":"save","id":"x","folder":"/a"}`: {Call: CallSave, ID: "x", Folder: "/a"},
		`{"call":"clear-alarm","id":"x"} more`:   {Call: CallClearAlarm, ID: "x"},
	} {
		if got, err := ReadRequest(strings.NewReader(text)); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %+v, %v", text, got, err)
		}
	}
	for _, text := range []string{
		``, `{}`, `[]`, `{"call":"cleanup"`,
		`{"call":"delete-all"}`,
		`{"call":"cleanup","dry_run":true}`, // from a newer build
		`{"call":"discard"}`, `{"call":"discard","id":"1f3a"}`, `{"call":"discard","ids":[]}`, `{"call":"discard","ids":["x",""]}`,
		`{"call":"save","id":"x"}`, `{"call":"save","folder":"/a"}`, `{"call":"save","id":"x","folder":"a"}`, `{"call":"sync","folder":"/a"}`, `{"call":"clear-alarm"}`,
		`{"call":"changes","id":"1f3a"}`, `{"call":"cleanup","id":"1f3a"}`,
		`{"call":"stop","wait":-1}`, `{"call":"status","wait":1}`,
		`{"call":"discard","id":"` + strings.Repeat("x", 1<<20) + `"}`,
	} {
		if got, err := ReadRequest(strings.NewReader(text)); !errors.Is(err, ErrRequest) || !reflect.DeepEqual(got, Request{}) {
			t.Errorf("%.60s: %+v, %v", text, got, err)
		}
	}
	for call := range calls { // what this build sends is what it reads
		req := Request{Call: call}
		if calls[call].id {
			req.ID = "x"
		}
		if calls[call].ids {
			req.IDs = []string{"x"}
		}
		if calls[call].folder {
			req.Folder = "/x"
		}
		data, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ReadRequest(bytes.NewReader(data)); err != nil {
			t.Error(err)
		}
	}
}

// A status that lacks everything does not say that all is well.
func TestEmptyStatus(t *testing.T) {
	var st Status
	if err := json.Unmarshal([]byte(`{}`), &st); err != nil {
		t.Fatal(err)
	}
	if st.Online || st.Pending.None() || !st.Looked.IsZero() {
		t.Errorf("%+v", st)
	}
	if data, err := json.Marshal(st); err != nil || !strings.Contains(string(data), `"pending":null`) || !strings.Contains(string(data), `"online":false`) {
		t.Errorf("%s, %v", data, err)
	}
}
