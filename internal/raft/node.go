package raft

import (
	"context"
	"fmt"
	"math/rand/v2"
	cfg "single_raft/internal/config"
	sm "single_raft/internal/state_machine"
	"sync"
	"time"
)

type Node struct {
	stateMachine        *sm.KVStateMachine
	transport           Transport
	leaderTimeoutTicker *time.Ticker
	mtx                 sync.Mutex
	// 持久化状态
	storage storage
	// 易失性状态
	commitIndex int
	lastApplied int
	// leaders
	state State
	//   每台服务器node ID -> 下一条发给node的日志index
	nextIndex map[int]int
	//   每台服务器node ID -> 已知复制到该服务器上的最高日志索引
	matchIndex map[int]int
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []*LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type MainLoopArgs struct {
	ctx context.Context
}

type MainLoopReply struct {
}

func GenerateLeaderTimeoutDuration() time.Duration {
	configInstance := cfg.GetRaftConfigure()
	lower := configInstance.GetLeaderElectionTimeoutLower()
	upper := configInstance.GetLeaderElectionTimeoutUpper()
	timeWait := lower + rand.IntN(upper-lower)
	leaderTimeoutDuration := time.Duration(timeWait) * time.Millisecond

	return leaderTimeoutDuration
}

func NewNode(id int, name string, transport Transport) *Node {

	leaderTimeoutDuration := GenerateLeaderTimeoutDuration()
	leaderTimeoutTicker := time.NewTicker(leaderTimeoutDuration)

	return &Node{
		stateMachine:        sm.NewKVStateMachine(),
		transport:           transport,
		leaderTimeoutTicker: leaderTimeoutTicker,
		storage:             NewMemoryStorage(id, name),
		commitIndex:         0,
		lastApplied:         0,
		state:               FollowerState,
		nextIndex:           make(map[int]int),
		matchIndex:          make(map[int]int),
	}
}

func (n *Node) resetLeaderTimeoutTicker() {
	leaderTimeoutDuration := GenerateLeaderTimeoutDuration()
	n.leaderTimeoutTicker.Reset(leaderTimeoutDuration)
}

func (n *Node) MainLoop(args *MainLoopArgs) (MainLoopReply, error) {

	for {
		select {
		case <-args.ctx.Done():
			return MainLoopReply{}, nil
		// 超时则发起选举
		case <-n.leaderTimeoutTicker.C:
			err := n.handleNodeLeaderTimeout()
			if err != nil {
				cfg.Logger.Error("failed to handle node leader timeout event", "id", n.storage.getNodeID())
				return MainLoopReply{}, err
			}
		default:
		}
	}
}

// "每当 AppendEntries 成功返回，
//
//	领导者便知道跟随者的日志与自己的日志直至（并包括）这些新条目为止是完全一致的。"
//
// "如果跟随者的日志与领导者的日志不一致， 则 AppendEntries 的一致性检查将在下一次
//
//	AppendEntries RPC 中失败。被拒绝后，领导者递减 nextIndex 并重试
//	AppendEntries RPC。最终 nextIndex 将达到领导者与跟随者日志匹配的位置。"
func (n *Node) leaderHandleAppendEntriesReply(nodeID int, reply *AppendEntriesReply) error {
	cfg.Logger.Debug("leader handle follower AppendEntries reply",
		"leader id", n.storage.getNodeID(), "follower id", nodeID)
	n.mtx.Lock()
	defer n.mtx.Unlock()
	if n.state != LeaderState {
		cfg.Logger.Error("The node state is not leader",
			"id", n.storage.getNodeID(), "state", n.state.String())
		return ErrNodeStateMismatch
	}

	currentTerm := n.storage.getCurrentTerm()
	// follower知道更大的任期，自己的leader身份已经过时，转变为follower
	if reply.Term > currentTerm {
		if reply.Success {
			// 不可能成功
			panic("reply.Term > currentTerm & reply.Success == true")
		}
		n.storage.setCurrentTerm(reply.Term)
		n.storage.clearVotedFor()
		n.state = FollowerState
		cfg.Logger.Warn("The node receives a higher term and reverts to the Follower state", "Id", n.storage.getCurrentTerm())
		return nil
	} else if reply.Term == currentTerm {
		if reply.Success {
			// 成功追加
			n.nextIndex[nodeID] = n.storage.lastLogIndex() + 1
			n.matchIndex[nodeID] = n.storage.lastLogIndex()
			cfg.Logger.Info("leader send AppendEntries to follower success",
				"leader id", n.storage.getNodeID(), "follower id", nodeID)
		} else {
			// term相同，可能是follower缺少日志
			n.nextIndex[nodeID] = max(n.nextIndex[nodeID]-1, 1)
		}
	}

	return nil
}

// no lock
func (n *Node) nodeTurnToLeader() {
	nodesIDList := n.transport.GetNodeIDList()
	n.state = LeaderState
	for _, nodeID := range nodesIDList {
		n.nextIndex[nodeID] = n.storage.lastLogIndex() + 1
		n.matchIndex[nodeID] = 0
	}
}

func (n *Node) sendAppendEntriesToAllNode() error {

	var sendAppendEntriesWG sync.WaitGroup

	sendAppendEntriesFunc := func(nodeID int) {
		// 如果为心跳包，leader的nextIndex已经初始化为lastLogIndex+1

		prevLogIndex, ok := n.nextIndex[nodeID]
		if !ok {
			panic(fmt.Sprintf("leader n.nextIndex[%V] not exist", nodeID))
		}
		prevLogTerm, err := n.storage.logTerm(prevLogIndex)
		if err != nil {
			cfg.Logger.Error("failed to get prev log term", "err", err)
			return
		}

		var entries []*LogEntry

		args := &AppendEntriesArgs{
			Term:         n.storage.getCurrentTerm(),
			LeaderID:     n.storage.getNodeID(),
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      nil,
			LeaderCommit: n.commitIndex,
		}
	}

	return nil
}

func (n *Node) handleNodeLeaderTimeout() error {
	if n.state != FollowerState {
		return nil
	}
	cfg.Logger.Info("follower timeout, become candidate", "id", n.storage.getNodeID())
	n.state = CandidateState

	n.handleCandidateVoted()

	// 节点成功选举
	if n.state == LeaderState {
		n.leaderTimeoutTicker.Stop()

		args := &AppendEntriesArgs{
			Term:         n.storage.getCurrentTerm(),
			LeaderID:     n.storage.getNodeID(),
			PrevLogIndex: n.storage.lastLogIndex(),
			PrevLogTerm:  prevLogTerm,
			Entries:      nil,
			LeaderCommit: n.commitIndex,
		}

		var sendAppendEntriesWG sync.WaitGroup
		// 发送心跳包
		sendAppendEntriesFunc := func(nodeID int) {

			defer sendAppendEntriesWG.Done()
			reply, err := n.transport.SendAppendEntriesRPC(nodeID, args)
			if err != nil {
				cfg.Logger.Error("leader append entries error",
					"id", n.storage.getNodeID())
				return
			}
			err = n.leaderHandleAppendEntriesReply(nodeID, reply)
			if err != nil {
				cfg.Logger.Error("leaderHandleAppendEntriesReply error")
				return
			}

			//n.mtx.Lock()
			//if n.state != LeaderState {
			//}
			//n.mtx.Unlock()
		}

		for _, nodeID := range n.transport.GetNodeIDList() {
			sendAppendEntriesWG.Add(1)
			go sendAppendEntriesFunc(nodeID)
		}
		sendAppendEntriesWG.Wait()
	} else {
		// else 包括节点继续保持candidate(选举分歧),
		// 转变为follower(收到更大的term)
		n.resetLeaderTimeoutTicker()
	}
}

func (n *Node) handleCandidateVoted() {
	// 发起选举后，将currentTerm加1
	currentTerm := n.storage.getCurrentTerm() + 1
	n.storage.setCurrentTerm(currentTerm)

	nodesIDList := n.transport.GetNodeIDList()
	lastLogTerm, err := n.storage.logTerm(n.storage.lastLogIndex())
	if err != nil {
		cfg.Logger.Error("failed to get last log term", "err", err)
	}
	voteArgs := &RequestVoteArgs{
		Term:         currentTerm,
		CandidateID:  n.storage.getNodeID(),
		LastLogIndex: n.storage.lastLogIndex(),
		LastLogTerm:  lastLogTerm,
	}

	// 投票给自己
	var votes int = 1
	n.mtx.Lock()
	n.storage.setVotedFor(n.storage.getNodeID())
	n.mtx.Unlock()

	// 如果只有一个节点，则直接成为leader
	if len(nodesIDList) == 1 {
		n.nodeTurnToLeader()
		return
	}

	var moreThanHalf int = len(nodesIDList)/2 + 1

	var sendRequestVoteWG sync.WaitGroup

	// 遍历所有node，拉票
	sendRequestVoteFunc := func(nodeID int) {
		defer sendRequestVoteWG.Done()
		if nodeID == n.storage.getNodeID() {
			return
		}

		n.mtx.Lock()
		if n.state == LeaderState {
			n.mtx.Unlock()
			return
		}
		n.mtx.Unlock()

		reply, err := n.transport.SendRequestVoteRPC(nodeID, voteArgs)
		if err != nil {
			cfg.Logger.Error("failed to send request vote rpc", "err", err, "dst ID", nodeID)
			return
		}

		// 如果收到term比当前term大的回复，说明有其他节点成为了leader,
		// 需要更新currentTerm，并转变为follower，并退出选举
		if reply.Term > currentTerm {
			n.mtx.Lock()
			n.storage.setCurrentTerm(reply.Term)
			n.storage.clearVotedFor()
			n.state = FollowerState
			n.mtx.Unlock()
			return
		}

		// 如果收到term和当前term相同，并且投票给candidate，则计数
		if reply.Term == currentTerm &&
			reply.VoteGranted {
			n.mtx.Lock()
			// node其他协程接收到其他节点当选信息，退回Follower
			if n.state != CandidateState {
				n.mtx.Unlock()
				return
			}
			votes++
			if votes >= moreThanHalf {
				cfg.Logger.Info("candidate voted by more than half nodes, become leader", "id", n.storage.getNodeID())
				n.nodeTurnToLeader()
			}

			n.mtx.Unlock()
		}
		return
	}

	for _, nodeID := range nodesIDList {
		sendRequestVoteWG.Add(1)
		go sendRequestVoteFunc(nodeID)
	}

	sendRequestVoteWG.Wait()

	// 如果投票数小于moreThanHalf，则转变为follower
	if votes < moreThanHalf {
		n.state = FollowerState
	}
}

// 此处的node为follower, invoked by leader
func (n *Node) AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	n.mtx.Lock()
	defer n.mtx.Unlock()
	// 1. 如果任期号小于当前任期号，拒绝请求
	// leader之后需要判断： 如果reply.Term == currentTerm, leader需要回退日志，重发
	// 如果reply.Term > currentTerm, leader需要更新currentTerm，转变为follower
	currentTerm := n.storage.getCurrentTerm()
	if args.Term < currentTerm {
		return &AppendEntriesReply{
			Term:    currentTerm,
			Success: false,
		}, nil
	} else if args.Term > currentTerm {
		n.storage.setCurrentTerm(args.Term)
		n.storage.clearVotedFor()
	}
	n.state = FollowerState

	// 2. 如果日志中没有与prevLogIndex和prevLogTerm匹配的日志条目，拒绝请求
	// leader收到后一般回退日志，重发
	prevLogTerm, err := n.storage.logTerm(args.PrevLogIndex)
	if err != nil || prevLogTerm != args.PrevLogTerm {
		return &AppendEntriesReply{
			Term:    currentTerm,
			Success: false,
		}, nil
	}

	// 3. 如果存在冲突的日志条目（相同index但不同term），删除该条目和之后的所有条目
	var appendFrom int = len(args.Entries)
	for i, entry := range args.Entries {
		logIndex := args.PrevLogIndex + 1 + i
		logTerm, err := n.storage.logTerm(logIndex)
		if err != nil {
			appendFrom = i
			break
		} else if logTerm != entry.Term {
			appendFrom = i
			if err := n.storage.truncateLogsFrom(logIndex); err != nil {
				cfg.Logger.Error("failed to truncate logs from index", "index", logIndex, "err", err)
				return nil, err
			}
			break
		}
	}

	// 4. 追加任何尚未存在的日志条目
	if err := n.storage.appendLogs(args.Entries[appendFrom:]); err != nil {
		cfg.Logger.Error("failed to append logs", "err", err)
		return nil, err
	}

	// 同步commitIndex
	if args.LeaderCommit > n.commitIndex {
		n.commitIndex = min(args.LeaderCommit, n.storage.lastLogIndex())
	}

	n.resetLeaderTimeoutTicker()

	return &AppendEntriesReply{
		Term:    currentTerm,
		Success: true,
	}, nil
}

// 此处的node为follower, invoked by candidate
func (n *Node) RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	if args.Term < n.storage.getCurrentTerm() {
		return &RequestVoteReply{
			Term:        n.storage.getCurrentTerm(),
			VoteGranted: false,
		}, nil
	} else if args.Term > n.storage.getCurrentTerm() {
		n.storage.setCurrentTerm(args.Term)
		n.storage.clearVotedFor()
		n.state = FollowerState
	}

	nodeLastLogTerm, err := n.storage.logTerm(n.storage.lastLogIndex())
	if err != nil {
		panic(fmt.Sprintf("failed to get last log term: %v", err))
	}

	// 判断candidate的日志是否至少和当前节点一样新
	upToDate := args.LastLogTerm > nodeLastLogTerm ||
		(args.LastLogTerm == nodeLastLogTerm &&
			args.LastLogIndex >= n.storage.lastLogIndex())

	// follower还没有投票，或者已经投票给了这个candidate（重传），并且candidate的日志至少和当前节点一样新，那么就投票给candidate
	// 判断candidate的日志是否至少和当前节点一样新，防止投票给一个日志过旧的candidate，导致系统无法进展
	if (n.storage.getVotedFor() == nil || *n.storage.getVotedFor() == args.CandidateID) &&
		upToDate {
		n.storage.setVotedFor(args.CandidateID)
		return &RequestVoteReply{
			Term:        n.storage.getCurrentTerm(),
			VoteGranted: true,
		}, nil
	}

	return &RequestVoteReply{
		Term:        n.storage.getCurrentTerm(),
		VoteGranted: false,
	}, nil
}
