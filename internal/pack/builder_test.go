package pack

import "testing"

func TestObjectSize(t *testing.T) {
	b, err := NewBuilder(KindData)
	if err != nil {
		t.Fatal(err)
	}
	stored := int64(0)
	for n := 1; n < 200; n += 50 {
		if _, err := b.Add(make([]byte, n)); err != nil {
			t.Fatal(err)
		}
		stored += int64(n)
	}
	want := b.Size()
	body, err := b.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if got := ObjectSize(b.Count(), stored); got != int64(want) || got != int64(len(body)) {
		t.Errorf("%d bytes, but the pack has %d", got, len(body))
	}
}
