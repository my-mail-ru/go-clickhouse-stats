package clickhousestats

import (
	"encoding/json"
	"reflect"
)

type transformer interface {
	transform(reflect.Value) (any, error)
}

type transformers struct {
	val transformer
	ptr transformer
}

func (t transformers) get(isPtr bool) transformer {
	if isPtr {
		return t.ptr
	}

	return t.val
}

type (
	transformTrivialVal struct{}
	transformTrivialPtr struct{}
	transformJSONVal    struct{}
	transformJSONPtr    struct{}
	transformMSVal      struct{}
	transformMSPtr      struct{}
	transformUSVal      struct{}
	transformUSPtr      struct{}
	transformNSVal      struct{}
	transformNSPtr      struct{}
)

var transformTrivial = transformers{
	val: transformTrivialVal{},
	ptr: transformTrivialPtr{},
}

func (transformTrivialVal) transform(val reflect.Value) (any, error) {
	return val.Interface(), nil
}

func (transformTrivialPtr) transform(val reflect.Value) (any, error) {
	if val.IsNil() {
		return nil, nil
	}

	return val.Interface(), nil
}

var transformJSON = transformers{
	val: transformJSONVal{},
	ptr: transformJSONPtr{},
}

func (transformJSONVal) transform(val reflect.Value) (any, error) {
	b, err := json.Marshal(val.Interface()) // TODO use /v2
	if err != nil {
		return nil, err
	}

	return b2s(b), nil
}

func (transformJSONPtr) transform(val reflect.Value) (any, error) {
	if val.IsNil() {
		return nil, nil
	}

	b, err := json.Marshal(val.Interface()) // TODO use /v2
	if err != nil {
		return nil, err
	}

	return b2s(b), nil
}

var transformMS = transformers{
	val: transformMSVal{},
	ptr: transformMSPtr{},
}

func (transformMSVal) transform(val reflect.Value) (any, error) {
	return val.Interface().(UnixMillier).UnixMilli(), nil
}

func (transformMSPtr) transform(val reflect.Value) (any, error) {
	if val.IsNil() {
		return nil, nil
	}

	return val.Interface().(UnixMillier).UnixMilli(), nil
}

var transformUS = transformers{
	val: transformUSVal{},
	ptr: transformUSPtr{},
}

func (transformUSVal) transform(val reflect.Value) (any, error) {
	return val.Interface().(UnixMicroer).UnixMicro(), nil
}

func (transformUSPtr) transform(val reflect.Value) (any, error) {
	if val.IsNil() {
		return nil, nil
	}

	return val.Interface().(UnixMicroer).UnixMicro(), nil
}

var transformNS = transformers{
	val: transformNSVal{},
	ptr: transformNSPtr{},
}

func (transformNSVal) transform(val reflect.Value) (any, error) {
	return val.Interface().(UnixNanoer).UnixNano(), nil
}

func (transformNSPtr) transform(val reflect.Value) (any, error) {
	if val.IsNil() {
		return nil, nil
	}

	return val.Interface().(UnixNanoer).UnixNano(), nil
}
