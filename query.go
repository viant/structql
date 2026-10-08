package structql

import (
	"fmt"
	"github.com/viant/sqlparser"
	"github.com/viant/sqlparser/query"
	node "github.com/viant/structql/node"
	sparser "github.com/viant/structql/parser"
	"github.com/viant/xunsafe"
	"reflect"
	"strconv"
	"strings"
)

// Query represents a selector
type Query struct {
	query     string
	sel       *query.Select
	source    reflect.Type
	destSlice *xunsafe.Slice
	Limit     int
	node      *Node
	mapper    *Mapper
	walker    *Walker
	CompType  reflect.Type
	Binding   *node.Binding
}

// Type returns dest slice type
func (s *Query) Type() reflect.Type {
	return s.destSlice.Type
}

// StructType returns dest struct type
func (s *Query) StructType() reflect.Type {
	return unwrapStruct(s.destSlice.Type)
}

// Select returns selection result
func (s *Query) Select(source interface{}) (interface{}, error) {
	destSlicePtrValue := reflect.New(s.destSlice.Type)
	sourceLen := s.walker.Count(source)
	destSlicePtrValue.Elem().Set(reflect.MakeSlice(s.destSlice.Type, 0, sourceLen))
	destSlicePtr := destSlicePtrValue.Interface()
	destPtr := xunsafe.AsPointer(destSlicePtr)
	appender := s.destSlice.Appender(destPtr)
	if err := s.mapper.Map(s.walker, source, appender); err != nil {
		return nil, err
	}
	return destSlicePtr, nil
}

// First returns the first selection result
func (s *Query) First(source interface{}) (interface{}, error) {
	destSlicePtrValue := reflect.New(s.destSlice.Type)
	sourceLen := s.walker.Count(source)
	destSlicePtrValue.Elem().Set(reflect.MakeSlice(s.destSlice.Type, 0, sourceLen))
	destSlicePtr := destSlicePtrValue.Interface()
	destPtr := xunsafe.AsPointer(destSlicePtr)
	appender := s.destSlice.Appender(destPtr)
	if err := s.mapper.Map(s.walker, source, appender); err != nil {
		return nil, err
	}
	if s.destSlice.Len(destPtr) == 0 {
		return nil, nil
	}
	return s.destSlice.ValuePointerAt(destPtr, 0), nil
}

func unwrapStruct(p reflect.Type) reflect.Type {
	if p == nil {
		return nil
	}
	switch p.Kind() {
	case reflect.Struct:
		return p
	case reflect.Ptr:
		return unwrapStruct(p.Elem())
	case reflect.Slice:
		return unwrapStruct(p.Elem())
	}
	return nil
}

// NewQuery parses SQL once and compiles a selector.
func NewQuery(SQL string, source, dest reflect.Type, values ...interface{}) (*Query, error) {
	parsed, err := sqlparser.ParseQuery(SQL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse %w, %v", err, SQL)
	}
	return NewQueryFromSelect(SQL, parsed, source, dest, values...)
}

// NewQueryFromSelect compiles an already parsed SELECT without reparsing SQL.
// The caller must not mutate parsed after this call; the query retains it.
// SQL is retained for query identity and diagnostics, not parsed a second time.
func NewQueryFromSelect(SQL string, parsed *query.Select, source, dest reflect.Type, values ...interface{}) (*Query, error) {
	if unwrapStruct(source) == nil {
		return nil, fmt.Errorf("invalid source type: %v", source)
	}
	if parsed == nil || parsed.From.X == nil || len(parsed.List) == 0 {
		return nil, fmt.Errorf("StructQL requires a SELECT query with a source and projection")
	}
	for _, item := range parsed.List {
		if item == nil || item.Expr == nil {
			return nil, fmt.Errorf("StructQL requires a nonempty projection")
		}
	}
	ret := &Query{query: SQL, sel: parsed, source: source, Binding: &node.Binding{}}
	value := &node.Values{Values: values, Bindings: ret.Binding}
	var err error
	from := strings.Trim(sqlparser.Stringify(ret.sel.From.X), "`")
	sel, err := sparser.ParseSelector(from)
	if err != nil {
		return nil, fmt.Errorf("invalid from: %w, %v", err, from)
	}

	if ret.node, err = NewNode(source, sel, value); err != nil {
		return nil, err
	}
	src := unwrapStruct(ret.node.LeafType())
	if ret.mapper, err = NewMapper(src, unwrapStruct(dest), ret.sel); err != nil {
		return nil, err
	}
	if limit := ret.sel.Limit; limit != nil {
		ret.Limit, _ = strconv.Atoi(limit.Value)
	}
	ret.walker = NewWalker(ret.node)
	ret.CompType = ret.mapper.dest
	if dest == nil {
		dest = reflect.PtrTo(ret.CompType)
	}
	if dest.Kind() != reflect.Slice {
		dest = reflect.SliceOf(dest)
	}
	ret.destSlice = xunsafe.NewSlice(dest)

	if ret.sel.Qualify != nil {
		leaf := ret.node.Leaf()

		if leaf.expr != nil {
			return nil, fmt.Errorf("[] expr and WHERE clause can not be used for the same node")
		}
		if leaf.expr, leaf.exprSel, err = compileCriteria("t", ret.sel.Qualify, leaf.ownerType, value); err != nil {
			return nil, err
		}
	}
	return ret, nil
}
