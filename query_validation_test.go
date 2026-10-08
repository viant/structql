package structql

import (
	"github.com/viant/sqlparser"
	"github.com/viant/sqlparser/query"
	"reflect"
	"testing"
)

func TestNewQueryRejectsIncompleteSQL(t *testing.T) {
	type row struct{ ID int }
	for _, sql := range []string{"", "SELECT", "SELECT FROM `/`", "SELECT ID", "DELETE FROM `/`", "SELECT ID FROM"} {
		t.Run(sql, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("unexpected panic: %v", p)
				}
			}()
			if _, err := NewQuery(sql, reflect.TypeOf([]row{}), reflect.TypeOf([]row{})); err == nil {
				t.Fatal("invalid SQL accepted")
			}
		})
	}
}
func TestNewQueryRejectsNilSource(t *testing.T) {
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("panic: %v", p)
		}
	}()
	if _, err := NewQuery("SELECT ID FROM `/`", nil, nil); err == nil {
		t.Fatal("nil source accepted")
	}
}

func TestNewQueryFromSelect(t *testing.T) {
	type row struct{ ID int }
	SQL := "SELECT ID FROM `/` WHERE ID > 1"
	parsed, err := sqlparser.ParseQuery(SQL)
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := NewQueryFromSelect(SQL, parsed, reflect.TypeOf([]row{}), reflect.TypeOf([]row{}))
	if err != nil {
		t.Fatal(err)
	}
	result, err := compiled.Select([]row{{ID: 1}, {ID: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result, &[]row{{ID: 2}}) {
		t.Fatalf("%#v", result)
	}
	for _, bad := range []*query.Select{nil, {}, {List: parsed.List}, {From: parsed.From}, {From: parsed.From, List: query.List{nil}}} {
		if _, err := NewQueryFromSelect(SQL, bad, reflect.TypeOf([]row{}), nil); err == nil {
			t.Fatal("incomplete AST accepted")
		}
	}
}
