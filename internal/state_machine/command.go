package statemachine

import (
	"fmt"
	"strings"
)

var ErrGetNonExistentKey = fmt.Errorf("get non-existent key")

type Command struct {
	OriginalCommand string
	CommandType     string // set, get, delete
	Key             string
	ValueType       ValueType
	Value           *string // 仅 set 命令使用
}

func NewCommand(command string) (*Command, error) {
	parts := strings.Split(command, " ")
	if len(parts) < 2 {
		return nil, fmt.Errorf("%w: %T", ErrInvalidCommand, command)
	}
	switch parts[0] {
	case "set":
		// set x int 1
		if len(parts) != 4 {
			return nil, fmt.Errorf("%w: %T", ErrInvalidCommand, command)
		}

		valueType, err := NewValueTypeFromString(parts[2])
		if err != nil {
			return nil, fmt.Errorf("%w: %T", ErrInvalidCommand, command)
		}
		return &Command{
			OriginalCommand: command,
			CommandType:     "set",
			Key:             parts[1],
			ValueType:       valueType,
			Value:           &parts[3],
		}, nil
	case "get":
		if len(parts) != 2 {
			return nil, fmt.Errorf("%w: %T", ErrInvalidCommand, command)
		}
		return &Command{
			OriginalCommand: command,
			CommandType:     "get",
			Key:             parts[1],
			Value:           nil,
		}, nil
	case "delete":
		if len(parts) != 2 {
			return nil, fmt.Errorf("%w: %T", ErrInvalidCommand, command)
		}
		return &Command{
			OriginalCommand: command,
			CommandType:     "delete",
			Key:             parts[1],
			Value:           nil,
		}, nil
	default:
		return nil, fmt.Errorf("%w: %T", ErrInvalidCommand, command)
	}
}
