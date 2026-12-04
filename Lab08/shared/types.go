package shared

import "sync"

type MessageType int

const (
	ACK MessageType = iota
	REQ
	SYNC
	SYNC_ACK
	OP
)

type Operation struct {
	Action string
	NodeId int
	Item   string
	Value  int
}

type Message struct {
	From int
	Op   Operation
	Type MessageType
}

type Storage[T any] map[string]T

type Node[T any] struct {
	Id            int
	LocalData     Storage[T]
	IsPrimary     bool
	Actions       chan Operation
	MyMessages    chan Message
	OtherMessages []chan Message
	PendingACK    *sync.WaitGroup
	Report        chan string
	Wg            *sync.WaitGroup
}
