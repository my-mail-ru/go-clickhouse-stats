package clickhousestats

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/gofrs/uuid/v5"
	"github.com/google/go-cmp/cmp"
)

type testConn struct {
	driver.Conn // unexpected method call will panic
	schema      []columnSchema
}

func (tc testConn) Select(_ context.Context, destI any, _ string, _ ...any) error {
	dest, ok := destI.(*[]columnSchema)
	if !ok {
		return errors.New("testConn.Select: *[]columnSchema destination is required")
	}

	*dest = tc.schema

	return nil
}

type testWantFields struct {
	name           string
	idx            int
	transformTests []transformTest
}

type transformTest struct {
	name string
	in   any
	want any
}

type testDefinedType struct {
	ID uuid.UUID
}

type testDefinedTypeWithEmptyTag struct {
	_  struct{} `clickhousegate:""`
	ID uuid.UUID
}

type testJSON struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

func TestGetTypeDesc(t *testing.T) {
	now := time.Now()
	uid := uuid.Must(uuid.NewV7())

	tests := []struct {
		name       string
		val        any
		schema     []columnSchema
		wantQuery  string
		wantFields []testWantFields
		wantErr    error
	}{
		{
			name: "valid data",
			val: struct {
				_              struct{} `clickhousegate:"foobar, some useless option"`
				UserID         int
				Count          *int64
				Milli          time.Time
				NullableMilli  *time.Time
				Micro          time.Time
				NullableMicro  *time.Time
				Nano           time.Time
				NullableNano   *time.Time
				Custom         testJSON
				NullableCustom *testJSON
			}{},
			schema: []columnSchema{{
				Name: "user_id",
				Type: "Int32",
			}, {
				Name: "count",
				Type: "Nullable(Int64)",
			}, {
				Name: "milli",
				Type: "DateTime64(3)",
			}, {
				Name: "nullable_milli",
				Type: "Nullable(DateTime64(3))",
			}, {
				Name: "micro",
				Type: "DateTime64(6)",
			}, {
				Name: "nullable_micro",
				Type: "Nullable(DateTime64(6))",
			}, {
				Name: "nano",
				Type: "DateTime64(9)",
			}, {
				Name: "nullable_nano",
				Type: "Nullable(DateTime64(9))",
			}, {
				Name: "custom",
				Type: "JSON",
			}, {
				Name: "nullable_custom",
				Type: "Nullable(JSON)",
			}},
			wantQuery: "INSERT INTO foobar(user_id,count,milli,nullable_milli,micro,nullable_micro,nano,nullable_nano,custom,nullable_custom) VALUES (?,?,?,?,?,?,?,?,?,?)",
			wantFields: []testWantFields{{
				name: "UserID",
				idx:  1,
				transformTests: []transformTest{{
					name: "trivial",
					in:   1,
					want: 1,
				}},
			}, {
				name: "Count",
				idx:  2,
				transformTests: []transformTest{{
					name: "as is",
					in:   new(int),
					want: new(int),
				}, {
					name: "typed nil becomes untyped",
					in:   (*int)(nil),
					want: nil,
				}},
			}, {
				name: "Milli",
				idx:  3,
				transformTests: []transformTest{{
					name: "as is",
					in:   now,
					want: now.UnixMilli(),
				}},
			}, {
				name: "NullableMilli",
				idx:  4,
				transformTests: []transformTest{{
					name: "as is",
					in:   &now,
					want: now.UnixMilli(),
				}, {
					name: "nil",
					in:   (*time.Time)(nil),
					want: nil,
				}},
			}, {
				name: "Micro",
				idx:  5,
				transformTests: []transformTest{{
					name: "as is",
					in:   now,
					want: now.UnixMicro(),
				}},
			}, {
				name: "NullableMicro",
				idx:  6,
				transformTests: []transformTest{{
					name: "as is",
					in:   &now,
					want: now.UnixMicro(),
				}, {
					name: "nil",
					in:   (*time.Time)(nil),
					want: nil,
				}},
			}, {
				name: "Nano",
				idx:  7,
				transformTests: []transformTest{{
					name: "as is",
					in:   now,
					want: now.UnixNano(),
				}},
			}, {
				name: "NullableNano",
				idx:  8,
				transformTests: []transformTest{{
					name: "as is",
					in:   &now,
					want: now.UnixNano(),
				}, {
					name: "nil",
					in:   (*time.Time)(nil),
					want: nil,
				}},
			}, {
				name: "Custom",
				idx:  9,
				transformTests: []transformTest{{
					name: "as is",
					in:   testJSON{ID: 123, Name: "test"},
					want: `{"id":123,"name":"test"}`,
				}},
			}, {
				name: "NullableCustom",
				idx:  10,
				transformTests: []transformTest{{
					name: "as is",
					in:   &testJSON{ID: 123, Name: "test"},
					want: `{"id":123,"name":"test"}`,
				}, {
					name: "nil json",
					in:   (*testJSON)(nil),
					want: nil,
				}},
			}},
		},
		{
			name: "table name from type name: no tag",
			val:  testDefinedType{},
			schema: []columnSchema{{
				Name: "id",
				Type: "UUID",
			}},
			wantQuery: "INSERT INTO test_defined_type(id) VALUES (?)",
			wantFields: []testWantFields{{
				name: "ID",
				idx:  0,
				transformTests: []transformTest{{
					name: "uuid",
					in:   uid,
					want: uid,
				}},
			}},
		},
		{
			name: "table name from type name: empty tag",
			val:  testDefinedTypeWithEmptyTag{},
			schema: []columnSchema{{
				Name: "id",
				Type: "UUID",
			}},
			wantQuery: "INSERT INTO test_defined_type_with_empty_tag(id) VALUES (?)",
			wantFields: []testWantFields{{
				name: "ID",
				idx:  1,
				transformTests: []transformTest{{
					name: "uuid",
					in:   uid,
					want: uid,
				}},
			}},
		},
		{
			name: "table name from a tag without flags",
			val: struct {
				_  struct{} `clickhousegate:"test"`
				ID int
			}{},
			schema: []columnSchema{{
				Name: "id",
				Type: "Int",
			}},
			wantQuery: "INSERT INTO test(id) VALUES (?)",
			wantFields: []testWantFields{{
				name: "ID",
				idx:  1,
				transformTests: []transformTest{{
					name: "int",
					in:   1,
					want: 1,
				}},
			}},
		},
		{
			name:    "unsupported type",
			val:     123,
			wantErr: ErrNotStruct,
		},
		{
			name:    "can't guess a table name for anon type",
			val:     struct{ ID int }{},
			wantErr: ErrNoTable,
		},
		{
			name:    "empty struct",
			val:     struct{ private int }{},
			wantErr: ErrEmptyStruct,
		},
		{
			name: "missing field",
			val: struct {
				_     struct{} `clickhousegate:"foobar"`
				ID    int
				Extra string
			}{},
			schema: []columnSchema{{
				Name: "id",
				Type: "Int",
			}},
			wantErr: ErrMissingField,
		},
		{
			name: "pointer struct field for a non-nullable table column",
			val: struct {
				_   struct{} `clickhousegate:"foobar"`
				Val *int
			}{},
			schema: []columnSchema{{
				Name: "val",
				Type: "Int",
			}},
			wantErr: ErrNonNullable,
		},
		{
			name: "table column name conflict",
			val: struct {
				_  struct{} `clickhousegate:"foobar"`
				ID int
			}{},
			schema: []columnSchema{{
				Name: "ID",
				Type: "Int",
			}, {
				Name: "i_d",
				Type: "Int",
			}},
			wantErr: ErrColumnConflict,
		},
		{
			name: "invalid DateTime64 precision",
			val: struct {
				_         struct{} `clickhousegate:"foobar"`
				Timestamp time.Time
			}{},
			schema: []columnSchema{{
				Name: "timestamp",
				Type: "DateTime64(999999999999999999999999999)",
			}},
			wantErr: strconv.ErrRange,
		},
		{
			name: "unsupported DateTime64 precision",
			val: struct {
				_         struct{} `clickhousegate:"foobar"`
				Timestamp time.Time
			}{},
			schema: []columnSchema{{
				Name: "timestamp",
				Type: "DateTime64(7)",
			}},
			wantErr: ErrTimePrecision,
		},
	}

	for _, tt := range tests {
		cli := client{
			conn: testConn{
				schema: tt.schema,
			},
		}

		done := make(chan struct{})
		parallelErr := error(nil)
		parallelDesc := typeDesc{}
		typ := reflect.ValueOf(tt.val).Type()

		// simulate cache stampede
		go func() {
			parallelDesc, parallelErr = cli.getTypeDesc(typ)
			close(done)
		}()

		got, err := cli.getTypeDesc(typ)

		<-done

		if !errors.Is(err, tt.wantErr) {
			t.Fatalf("%s: got err: %v, want err: %v", tt.name, err, tt.wantErr)
		}

		if got.query != tt.wantQuery {
			t.Fatalf("%s: query doesn't match (-want +got):\n%s", tt.name, cmp.Diff(tt.wantQuery, got.query))
		}

		if len(got.fields) != len(tt.wantFields) {
			t.Fatalf("%s: field number doesn't match: got %d, want %d", tt.name, len(got.fields), len(tt.wantFields))
		}

		for i, gotField := range got.fields {
			wantField := tt.wantFields[i]

			if gotField.name != wantField.name {
				t.Fatalf("%s: field name doesn't match: got %s, want %s", tt.name, gotField.name, wantField.name)
			}

			if gotField.idx != wantField.idx {
				t.Fatalf("%s: field idx doesn't match: got %d, want %d", tt.name, gotField.idx, wantField.idx)
			}

			for _, transformTest := range wantField.transformTests {
				got, err := gotField.transformer.transform(reflect.ValueOf(transformTest.in))
				if err != nil {
					t.Fatalf("%s: field %s: %s: transform: unexpected error: %v", tt.name, gotField.name, transformTest.name, err)
				}

				if diff := cmp.Diff(transformTest.want, got); diff != "" {
					t.Errorf("%s: field %s: %s: transform: unexpected difference (-want +got):\n%s", tt.name, gotField.name, transformTest.name, diff)
				}
			}
		}

		// note that these results and errors aren't called "computed" and "cached"
		// because there's no defined goroutine execution order.
		if (err == nil) != (parallelErr == nil) {
			t.Errorf("%s: cached error mismatch: %v vs %v", tt.name, err, parallelErr)
		}

		if diff := cmp.Diff(got, parallelDesc, cmp.AllowUnexported(typeDesc{}, fieldDesc{})); diff != "" {
			t.Errorf("%s: cached typeDesc mismatch:\n%s", tt.name, diff)
		}
	}
}
