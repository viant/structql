package structql

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNullablePredicatesExecute(t *testing.T) {
	type row struct {
		ID     int
		Flag   *bool
		Amount *int
		Name   *string
	}
	yes, no := true, false
	one, two := 1, 2
	a, b := "a", "b"
	rows := []*row{{ID: 1}, {ID: 2, Flag: &no, Amount: &one, Name: &a}, {ID: 3, Flag: &yes, Amount: &two, Name: &b}}
	tests := []struct {
		where string
		want  string
	}{
		{"Flag = true", `[{"IDs":[3]}]`},
		{"Flag = false", `[{"IDs":[2]}]`},
		{"Flag != true", `[{"IDs":[2]}]`},
		{"Amount > 1", `[{"IDs":[3]}]`},
		{"Amount <= 1", `[{"IDs":[2]}]`},
		{"Name = 'b'", `[{"IDs":[3]}]`},
		{"Flag = true OR Amount = 1", `[{"IDs":[2,3]}]`},
	}
	for _, tc := range tests {
		t.Run(tc.where, func(t *testing.T) {
			q, err := NewQuery("SELECT ARRAY_AGG(ID) AS IDs FROM `/` WHERE "+tc.where+" LIMIT 1", reflect.TypeOf(rows), nil)
			require.NoError(t, err)
			got, err := q.Select(rows)
			require.NoError(t, err)
			data, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(data))
		})
	}
}
