package server

import (
	"context"
	"os"
	"os/signal"
	raft "single_raft/internal/raft"
	"sync"
)

type RaftServer struct {
	transport raft.Transport
	ctx       context.Context
	stop      context.CancelFunc
	wg        sync.WaitGroup
}

func NewRaftServer() *RaftServer {
	return &RaftServer{
		transport: nil,
		ctx:       nil,
		stop:      nil,
		wg:        sync.WaitGroup{},
	}
}

func (s *RaftServer) Init(nodesSize int) {
	s.transport = raft.NewMemoryTransport(nodesSize)
	s.ctx, s.stop = signal.NotifyContext(
		context.Background(),
		os.Interrupt,
	)
}

func (s *RaftServer) Start() {
	<-s.ctx.Done()
}

func (s *RaftServer) Interrupt() {
}

func (s *RaftServer) Destroy() {
}
