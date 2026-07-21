package statemachine

import "fmt"

type ValueType int

const (
	ValueTypeEmpty ValueType = iota
	ValueTypeInt
	ValueTypeString
	ValueTypeFloat
)

func NewValueTypeFromString(s string) (ValueType, error) {
	switch s {
	case "int":
		return ValueTypeInt, nil
	case "string":
		return ValueTypeString, nil
	case "float":
		return ValueTypeFloat, nil
	default:
		return ValueTypeEmpty, fmt.Errorf("unsupported value type: %s", s)
	}
}

type KV struct {
	Key   string
	Type  ValueType
	Value any
}

func NewKV(key string, value any) (*KV, error) {
	var typ ValueType
	switch value.(type) {
	case int:
		typ = ValueTypeInt
	case string:
		typ = ValueTypeString
	case float64:
		typ = ValueTypeFloat
	default:
		return nil, fmt.Errorf("unsupported value type: %T", typ)
	}
	return &KV{
		Key:   key,
		Type:  typ,
		Value: value,
	}, nil
}
