package structql

import (
	"reflect"
	"strings"
	"testing"
)

func TestProjectionValidationErrors(t *testing.T) {
	type row struct{ ID int }
	type result struct{ ID int }
	for _, tc := range []struct{ sql, want string }{
		{"SELECT COALESCE(ID, 0) AS ID FROM `/`", "unsupported projection function"},
		{"SELECT ABS(ID) AS ID FROM `/`", "unsupported projection function"},
		{"SELECT ID AS Missing FROM `/`", "failed to lookup dest field"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			_, err := NewQuery(tc.sql, reflect.TypeOf([]row{}), reflect.TypeOf([]result{}))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v; want %s", err, tc.want)
			}
		})
	}
}
