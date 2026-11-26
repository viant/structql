package structql

import (
	"reflect"
	"testing"
)

func TestPointerIntegerArrayAggregation(t *testing.T) {
	type record struct{ ID *int }
	type keys struct{ Values []int }
	first, zero, negative := 201, 0, -7
	input := []*record{{ID: &first}, {ID: nil}, {ID: &zero}, {ID: &negative}, {ID: &first}}
	q, err := NewQuery("SELECT ARRAY_AGG(ID) AS Values FROM `/` LIMIT 1", reflect.TypeOf(input), reflect.TypeOf((*keys)(nil)))
	if err != nil {
		t.Fatal(err)
	}
	result, err := q.First(input)
	if err != nil {
		t.Fatal(err)
	}
	got := result.(*keys).Values
	if !reflect.DeepEqual(got, []int{201, 0, -7, 201}) {
		t.Fatalf("aggregated keys %v", got)
	}
}

func TestPointerArrayAggregationPreservesDestinationOffset(t *testing.T) {
	type record struct {
		ID   *int
		Name *string
	}
	type keys struct {
		Padding int
		Values  []*int
		Names   []*string
	}
	id := 7
	name := "seven"
	input := []*record{{ID: &id, Name: &name}, {}}
	q, err := NewQuery("SELECT ARRAY_AGG(ID) AS Values, ARRAY_AGG(Name) AS Names FROM `/` LIMIT 1", reflect.TypeOf(input), reflect.TypeOf((*keys)(nil)))
	if err != nil {
		t.Fatal(err)
	}
	result, err := q.First(input)
	if err != nil {
		t.Fatal(err)
	}
	got := result.(*keys)
	if got.Padding != 0 || len(got.Values) != 1 || got.Values[0] != &id || len(got.Names) != 1 || got.Names[0] != &name {
		t.Fatalf("bad aggregation: %+v", got)
	}
}
