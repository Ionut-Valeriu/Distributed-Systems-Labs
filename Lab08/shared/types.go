package shared

import "sync"

type MessageType int

const (
	ACK MessageType = iota
	REQ
)

type Message struct {
	From   int
	Action Operation
	Type   MessageType
}

type Operation struct {
	Action string
	NodeId int
	Item   string
	Value  int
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
