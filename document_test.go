package rociadb

import (
	"errors"
	"testing"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

func TestNewDocumentPageMapsFields(t *testing.T) {
	p, err := newDocumentPage("x", [][]byte{[]byte(`{"a":1}`), []byte(`2`)}, []string{"i1", "i2"},
		&pb.PageResponse{NextCursor: "c2"}, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Items) != 2 || string(p.Items[0]) != `{"a":1}` || p.IDs[1] != "i2" || p.NextCursor != "c2" || p.TotalCount != 42 {
		t.Fatalf("page = %+v", p)
	}
}

func TestNewDocumentPageLastPageAndNoIDs(t *testing.T) {
	p, err := newDocumentPage("x", [][]byte{[]byte(`1`)}, nil, nil, 1)
	if err != nil || p.NextCursor != "" || len(p.IDs) != 0 {
		t.Fatalf("page = %+v, err = %v", p, err)
	}
}

func TestIDsLengthMismatch(t *testing.T) {
	_, err := newDocumentPage("listed documents", [][]byte{[]byte(`1`), []byte(`2`)}, []string{"only"}, nil, 2)
	var e *Error
	if !errors.As(err, &e) || e.Kind != KindDecode {
		t.Fatalf("err = %v", err)
	}
}

func TestOperatorAndDirectionMapping(t *testing.T) {
	if QueryEq.proto() != pb.QueryOperator_QUERY_OPERATOR_EQ ||
		QueryIn.proto() != pb.QueryOperator_QUERY_OPERATOR_IN ||
		QueryContains.proto() != pb.QueryOperator_QUERY_OPERATOR_CONTAINS ||
		QueryOperator(0).proto() != pb.QueryOperator_QUERY_OPERATOR_UNSPECIFIED {
		t.Fatal("operator mapping")
	}
	if SortAsc.proto() != pb.SortDirection_SORT_DIRECTION_ASC ||
		SortDesc.proto() != pb.SortDirection_SORT_DIRECTION_DESC ||
		SortDirection(9).proto() != pb.SortDirection_SORT_DIRECTION_UNSPECIFIED {
		t.Fatal("direction mapping")
	}
}

func TestDocumentPageDecode(t *testing.T) {
	p, _ := newDocumentPage("x", [][]byte{[]byte(`{"n":1}`), []byte(`{"n":"bad"}`)}, nil, nil, 2)
	var v struct{ N int }
	if err := p.Decode(0, &v); err != nil || v.N != 1 {
		t.Fatalf("Decode 0: %v %+v", err, v)
	}
	for name, err := range map[string]error{
		"bad item":      p.Decode(1, &v),
		"out of range":  p.Decode(2, &v),
		"negative":      p.Decode(-1, &v),
		"non pointer":   p.Decode(0, v),
		"nil pointer":   p.Decode(0, (*struct{ N int })(nil)),
		"untyped nil":   p.Decode(0, nil),
		"all non slice": p.DecodeAll(&v),
		"all non ptr":   p.DecodeAll([]int{}),
	} {
		var e *Error
		if !errors.As(err, &e) || e.Kind != KindDecode {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestDocumentPageDecodeAll(t *testing.T) {
	p, _ := newDocumentPage("x", [][]byte{[]byte(`{"n":1}`), []byte(`{"n":2}`)}, nil, nil, 2)
	out := []struct{ N int }{{N: 9}, {N: 9}, {N: 9}}
	if err := p.DecodeAll(&out); err != nil || len(out) != 2 || out[0].N != 1 || out[1].N != 2 {
		t.Fatalf("out = %+v, err = %v", out, err)
	}
	bad, _ := newDocumentPage("x", [][]byte{[]byte(`{"n":1}`), []byte(`[]`)}, nil, nil, 2)
	keep := []struct{ N int }{{N: 7}}
	err := bad.DecodeAll(&keep)
	var e *Error
	if !errors.As(err, &e) || keep[0].N != 7 || e.Kind != KindDecode {
		t.Fatalf("err = %v, keep = %+v", err, keep)
	}
}
