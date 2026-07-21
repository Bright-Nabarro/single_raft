package raft

import "fmt"

type Transport interface {
	SendAppendEntriesRPC(dstID int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	SendRequestVoteRPC(dstID int, args *RequestVoteArgs) (*RequestVoteReply, error)
	GetNodesSize() int
	GetNodeIDList() []int
}

type MemoryTransport struct {
	// ID -> Node
	nodes       map[int]*Node
	nodesIDList []int
}

func NewMemoryTransport(nodesSize int) *MemoryTransport {
	newMemoryTransport := MemoryTransport{
		nodes:       make(map[int]*Node, nodesSize),
		nodesIDList: make([]int, 0, nodesSize),
	}
	for nodeID := 1; nodeID <= nodesSize; nodeID++ {
		nodeName := fmt.Sprintf("Node%v", nodeID)
		newMemoryTransport.nodes[nodeID] = NewNode(nodeID, nodeName, &newMemoryTransport)
		newMemoryTransport.nodesIDList = append(newMemoryTransport.nodesIDList, nodeID)
	}

	return &newMemoryTransport
}

func (t *MemoryTransport) GetNodesSize() int {
	return len(t.nodes)
}

func (t *MemoryTransport) GetNodeIDList() []int {
	return t.nodesIDList
}

func (t *MemoryTransport) SendAppendEntriesRPC(dstID int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	node, exists := t.nodes[dstID]
	if !exists {
		return nil, ErrNodeNotFound
	}

	// 本质是占用另外一个节点的协程的上下文来处理，
	// 如果是真实环境，这里会变成一个监听AppendEntries的
	// 单独处理的协程
	return node.AppendEntries(args)
}

func (t *MemoryTransport) SendRequestVoteRPC(dstID int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	node, exists := t.nodes[dstID]
	if !exists {
		return nil, ErrNodeNotFound
	}

	return node.RequestVote(args)
}
