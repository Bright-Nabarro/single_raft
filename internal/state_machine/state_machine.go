package statemachine

import (
	"fmt"
)

var (
	ErrInvalidCommand = fmt.Errorf("invalid command")
)

type KVStateMachine struct {
	kvmap map[string]*KV
}

func NewKVStateMachine() *KVStateMachine {
	return &KVStateMachine{
		kvmap: make(map[string]*KV),
	}
}

func (sm *KVStateMachine) Apply(command *Command) (*KV, error) {
	switch command.CommandType {
	case "set":
		err := sm.Set(command.Key, command.ValueType, *command.Value)
		return nil, err
	case "get":
		kv, exists := sm.Get(command.Key)
		if !exists {
			return nil, ErrGetNonExistentKey
		}
		return kv, nil
	case "delete":
		err := sm.Delete(command.Key)
		return nil, err
	default:
		return nil, fmt.Errorf("%w: %T", ErrInvalidCommand, command.OriginalCommand)
	}
}

func (sm *KVStateMachine) Set(key string, valueType ValueType, value string) error {
	sm.kvmap[key] = &KV{
		Key:   key,
		Type:  valueType,
		Value: value,
	}
	return nil
}

func (sm *KVStateMachine) Get(key string) (*KV, bool) {
	kv, exists := sm.kvmap[key]
	if !exists {
		return nil, false
	}
	return kv, true
}

func (sm *KVStateMachine) Delete(key string) error {
	delete(sm.kvmap, key)
	return nil
}
