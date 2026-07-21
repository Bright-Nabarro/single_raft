package config

import (
	"sync"
)

type RaftConfigure struct {
	intialNodesSize            int
	leaderElectionTimeoutLower int //Millisecond
	leaderElectionTimeoutUpper int //Millisecond
	logDir                     string
}

func (cfg *RaftConfigure) GetInitialNodesSize() int {
	return cfg.intialNodesSize
}

func (cfg *RaftConfigure) GetLeaderElectionTimeoutLower() int {
	return cfg.leaderElectionTimeoutLower

}

func (cfg *RaftConfigure) GetLeaderElectionTimeoutUpper() int {
	return cfg.leaderElectionTimeoutUpper
}

var (
	instance          *RaftConfigure
	raftConfigureOnce sync.Once
)

func GetRaftConfigure() *RaftConfigure {
	raftConfigureOnce.Do(func() {
		instance = &RaftConfigure{
			intialNodesSize:            5,
			leaderElectionTimeoutLower: 150,
			leaderElectionTimeoutUpper: 300,
			logDir:                     "./log",
		}
	})

	return instance
}
