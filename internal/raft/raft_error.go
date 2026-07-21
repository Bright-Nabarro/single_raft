package raft

import "fmt"

var (
	ErrInternalLogicError = fmt.Errorf("internal code logic err")
	ErrIndexOutOfBounds   = fmt.Errorf("index out of bounds")
	ErrNodeNotFound       = fmt.Errorf("node not found")
	ErrNodeStateMismatch  = fmt.Errorf("node state mismatch")
)
