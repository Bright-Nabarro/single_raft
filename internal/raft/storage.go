package raft

import (
	cfg "single_raft/internal/config"
)

type storage interface {
	getNodeID() int
	getNodeName() string

	getCurrentTerm() int
	setCurrentTerm(term int)

	getVotedFor() *int
	setVotedFor(candidateID int)
	clearVotedFor()

	lastLogIndex() int
	// 返回指定index位置的日志任期
	logTerm(index int) (int, error)
	getLastLogTerm() (int, error)
	appendLogs(entries []*LogEntry) error
	// 从指定index开始截断日志
	truncateLogsFrom(index int) error
	// 返回第一层copy
	// 如果长度为0返回nil而不是空切片
	getLogsFrom(index int) ([]*LogEntry, error)
}

type memoryStorage struct {
	ID          int
	Name        string
	currentTerm int
	votedFor    *int
	logs        []*LogEntry
}

func NewMemoryStorage(id int, name string) *memoryStorage {
	return &memoryStorage{
		ID:          id,
		Name:        name,
		currentTerm: 0,
		votedFor:    nil,
		logs:        make([]*LogEntry, 0),
	}
}

func (s *memoryStorage) getLastLogTerm() (int, error) {
	return s.logTerm(s.lastLogIndex())
}

func (s *memoryStorage) getNodeID() int {
	return s.ID
}

func (s *memoryStorage) getNodeName() string {
	return s.Name
}

func (s *memoryStorage) getCurrentTerm() int {
	return s.currentTerm
}

func (s *memoryStorage) setCurrentTerm(term int) {
	s.currentTerm = term
}

func (s *memoryStorage) getVotedFor() *int {
	return s.votedFor
}

func (s *memoryStorage) setVotedFor(candidateID int) {
	s.votedFor = &candidateID
}

func (s *memoryStorage) clearVotedFor() {
	s.votedFor = nil
}

func (s *memoryStorage) lastLogIndex() int {
	return len(s.logs) - 1
}

func (s *memoryStorage) logTerm(index int) (int, error) {
	if index < 0 || index >= len(s.logs) {
		return 0, ErrIndexOutOfBounds
	}
	return s.logs[index].Term, nil
}

func (s *memoryStorage) appendLogs(entries []*LogEntry) error {
	s.logs = append(s.logs, entries...)
	return nil
}

func (s *memoryStorage) truncateLogsFrom(index int) error {
	if index < 0 || index > len(s.logs) {
		return ErrIndexOutOfBounds
	}
	s.logs = s.logs[:index]
	return nil
}

func (s *memoryStorage) getLogsFrom(index int) ([]*LogEntry, error) {
	// 返回第一层copy
	lenth := len(s.logs) - index
	if lenth < 0 {
		return nil, ErrIndexOutOfBounds
	} else if lenth == 0 {
		cfg.Logger.Debug("getLogsFrom index %d, no logs", index)
		return nil, nil
	}
	result := make([]*LogEntry, lenth)
	copy(result, s.logs[index:])
	return result, nil
}
