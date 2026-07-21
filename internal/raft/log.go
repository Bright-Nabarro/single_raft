package raft

import sm "single_raft/internal/state_machine"

type LogEntry struct {
	Term    int
	Command *sm.Command // 使用空格分隔 set a 1
}

func NewLogEntry(term int, command *sm.Command) *LogEntry {
	return &LogEntry{
		Term:    term,
		Command: command,
	}
}
