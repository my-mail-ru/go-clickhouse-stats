package clickhousestats

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"github.com/iancoleman/strcase"
)

type typeDesc struct {
	table  string
	query  string
	fields []fieldDesc
}

// fieldDesc is used every time the client.insert is called
type fieldDesc struct {
	name        string
	idx         int
	transformer transformer
}

// structFieldDesc is used only once during the parsing
type structFieldDesc struct {
	name  string
	idx   int
	typ   reflect.Type
	isPtr bool
}

// tableColumnDesc is used only once during the parsing
type tableColumnDesc struct {
	name          string
	timePrecision int
	isJSON        bool
	isNullable    bool
}

type typeCacheEntry struct {
	stampede chan struct{}
	desc     typeDesc
}

func (cli *client) getTypeDesc(typ reflect.Type) (typeDesc, error) {
	for {
		entryI, loaded := cli.typeCache.Load(typ) // duplicate Load/LoadOrStore to avoid redundant stub allocation
		if !loaded {
			stub := &typeCacheEntry{
				stampede: make(chan struct{}),
			}

			entryI, loaded = cli.typeCache.LoadOrStore(typ, stub)
			if !loaded {
				desc, err := cli.makeTypeDesc(typ)
				if err != nil {
					deleted := cli.typeCache.CompareAndDelete(typ, stub)
					close(stub.stampede)

					if !deleted {
						// don't log an error since it is unrelated to a cache stampede protection failure
						slog.Error("clickhousestats: getTypeDesc: out-of-sync stub cache entry modification", "op", "CompareAndDelete", "type", typ)
					}

					return typeDesc{}, err
				}

				swapped := cli.typeCache.CompareAndSwap(typ, stub, &typeCacheEntry{
					desc: desc,
				})
				close(stub.stampede)

				if !swapped {
					// just report it and return err=nil, since it's just a cache stampede protection failure and not an error
					slog.Error("clickhousestats: getTypeDesc: out-of-sync stub cache entry modification", "op", "CompareAndSwap", "type", typ)
				}

				return desc, nil
			}
		}

		entry := entryI.(*typeCacheEntry)

		if entry.stampede == nil {
			return entry.desc, nil
		}

		<-entry.stampede
	}
}

var (
	unixMillierIface = reflect.TypeOf((*UnixMillier)(nil)).Elem()
	unixMicroerIface = reflect.TypeOf((*UnixMicroer)(nil)).Elem()
	unixNanoerIface  = reflect.TypeOf((*UnixNanoer)(nil)).Elem()
)

func (cli *client) makeTypeDesc(typ reflect.Type) (typeDesc, error) {
	table, structFields, err := parseType(typ)
	if err != nil {
		return typeDesc{}, err
	}

	tableColumns, err := cli.getTableColumns(table)
	if err != nil {
		return typeDesc{}, err
	}

	query := strings.Builder{}
	query.WriteString("INSERT INTO ")
	query.WriteString(table)
	query.WriteRune('(')

	fields := make([]fieldDesc, len(structFields))

	// exported field count > 0 is checked in parseType, so an empty table just won't match here
	for i, structField := range structFields {
		neutral := toNeutral(structField.name)

		tableColumn, ok := tableColumns[neutral]
		if !ok {
			return typeDesc{}, fmt.Errorf("%v.%s %w %s", typ, structField.name, ErrMissingField, table)
		}

		if structField.isPtr && !tableColumn.isNullable {
			return typeDesc{}, fmt.Errorf("%v.%s: %w: %s.%s", typ, structField.name, ErrNonNullable, table, tableColumn.name)
		}

		transformer := transformTrivial

		switch {
		case tableColumn.isJSON:
			transformer = transformJSON
		case tableColumn.timePrecision == 3: // timePrecision is already validated in getTableColumns
			if structField.typ.Implements(unixMillierIface) {
				transformer = transformMS
			}
		case tableColumn.timePrecision == 6:
			if structField.typ.Implements(unixMicroerIface) {
				transformer = transformUS
			}
		case tableColumn.timePrecision == 9:
			if structField.typ.Implements(unixNanoerIface) {
				transformer = transformNS
			}
		}

		fields[i] = fieldDesc{
			name:        structField.name,
			idx:         structField.idx,
			transformer: transformer.get(structField.isPtr),
		}

		if i != 0 {
			query.WriteRune(',')
		}

		query.WriteString(tableColumn.name)
	}

	query.WriteString(") VALUES (?")

	for range len(fields) - 1 {
		query.WriteString(",?")
	}

	query.WriteRune(')')

	return typeDesc{
		table:  table,
		query:  query.String(),
		fields: fields,
	}, nil
}

func parseType(typ reflect.Type) (string, []structFieldDesc, error) {
	if typ.Kind() != reflect.Struct {
		return "", nil, fmt.Errorf("%w: %v", ErrNotStruct, typ)
	}

	var table string

	numField := typ.NumField()
	ret := make([]structFieldDesc, 0, numField)

	for i := range numField {
		field := typ.Field(i)

		tbl, ok := processStructTag(field)
		if ok {
			table = tbl
		}

		if !field.IsExported() {
			continue
		}

		ret = append(ret, structFieldDesc{
			name:  field.Name,
			idx:   i,
			typ:   field.Type,
			isPtr: field.Type.Kind() == reflect.Pointer,
		})
	}

	if len(ret) == 0 {
		return "", nil, fmt.Errorf("%v: %w", typ, ErrEmptyStruct)
	}

	if table == "" {
		if table = strcase.ToSnake(typ.Name()); table == "" {
			return "", nil, fmt.Errorf("%w %v", ErrNoTable, typ)
		}
	}

	return table, ret, nil
}

func processStructTag(field reflect.StructField) (string, bool) {
	if field.Name != "_struct" && field.Name != "_" {
		return "", false
	}

	tag := field.Tag.Get("clickhousegate")
	if tag == "" {
		return "", false
	}

	tag = trimTableName(tag)

	return tag, tag != ""
}

func trimTableName(s string) string {
	for i, c := range s {
		if c == ' ' || c == '\t' || c == ',' {
			return s[:i]
		}
	}

	return s
}

var (
	jsonRegexp     = regexp.MustCompile(`\bJSON\b`)
	nullableRegexp = regexp.MustCompile(`\bNullable\(`)

	// there's no "plain" DateTime64 type in clickhouse, and DateTime64 is
	// stored in the table schema as Datetime64(3)
	dt64Regexp = regexp.MustCompile(`\bDateTime64\((\d+)`)
)

type columnSchema struct {
	Name string `ch:"name"`
	Type string `ch:"type"`
}

// getTableColumns returns a map whose keys are neutral field names and values are names such as in a table schema.
func (cli *client) getTableColumns(table string) (map[string]tableColumnDesc, error) {
	var fields []columnSchema

	err := cli.conn.Select(context.Background(), &fields, "SELECT name, type FROM system.columns WHERE table=?", table)
	if err != nil {
		return nil, err
	}

	ret := make(map[string]tableColumnDesc, len(fields))

	for _, field := range fields {
		neutral := toNeutral(field.Name)
		if conflict, ok := ret[neutral]; ok {
			return nil, fmt.Errorf("%w %s: %s and %s", ErrColumnConflict, table, field.Name, conflict.name)
		}

		dt64match := dt64Regexp.FindStringSubmatch(field.Type)
		timePrecision := 0

		if len(dt64match) > 1 {
			timePrecision, err = strconv.Atoi(dt64match[1])
			if err != nil {
				return nil, fmt.Errorf("error parsing %s.%s %s: %w", table, field.Name, field.Type, err)
			}

			switch timePrecision {
			case 3, 6, 9:
			default:
				return nil, fmt.Errorf("%s.%s %s: %w", table, field.Name, field.Type, ErrTimePrecision)
			}
		}

		ret[neutral] = tableColumnDesc{
			name:          field.Name,
			timePrecision: timePrecision,
			isJSON:        jsonRegexp.MatchString(field.Type),
			isNullable:    nullableRegexp.MatchString(field.Type),
		}
	}

	return ret, nil
}

// toNeutral removes all _'s from the string and converts it to lowercase.
func toNeutral(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, "_", ""))
}
