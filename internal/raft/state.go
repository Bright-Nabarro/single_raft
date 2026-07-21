package raft

type State int

const (
	FollowerState State = iota
	CandidateState
	LeaderState
)

func (s State) String() string {
	switch s {
	case FollowerState:
		return "Follower"
	case CandidateState:
		return "Candidate"
	case LeaderState:
		return "Leader"
	default:
		panic("invalid state")
	}
}
