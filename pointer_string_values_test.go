package structql

import (
	"reflect"
	"testing"
)

func TestPointerStringArrayAggregationValues(t *testing.T) {
	type record struct {
		Name    *string
		Padding uintptr
	}
	type names struct {
		Padding int
		Values  []string
	}
	first, empty, unicode := "alpha", "", "hé界"
	input := []*record{{Name: &first}, {}, {Name: &empty}, {Name: &unicode}, {Name: &first}}
	q, err := NewQuery("SELECT ARRAY_AGG(Name) AS Values FROM `/` LIMIT 1", reflect.TypeOf(input), reflect.TypeOf((*names)(nil)))
	if err != nil {
		t.Fatal(err)
	}
	result, err := q.First(input)
	if err != nil {
		t.Fatal(err)
	}
	got := result.(*names)
	if got.Padding != 0 || !reflect.DeepEqual(got.Values, []string{"alpha", "", "hé界", "alpha"}) {
		t.Fatalf("pointer string values mismatch: count=%d", len(got.Values))
	}
}
