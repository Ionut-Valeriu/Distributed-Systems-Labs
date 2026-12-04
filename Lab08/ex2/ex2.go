package main

import (
	"fmt"
	"lab08/shared"
	"strconv"
	"strings"
	"sync"
)

type ItemData struct {
	Value     int
	PrimaryId int
}

type Node struct {
	Id              int
	LocalData       shared.Storage[ItemData]
	Mailbox         chan shared.Message
	SystemMailboxes []chan shared.Message
	Report          chan string
	Wg              *sync.WaitGroup
}

func (n *Node) MakeReport(msg string, forDebug bool) {
	if forDebug && !debug {
		return
	}
	n.Report <- "[Node " + strconv.Itoa(n.Id) + "]: " + msg
}

func (n *Node) TreatOp(op shared.Operation) {
	action := strings.ToLower(op.Action)
	switch action {
	case "sync":
		n.MakeReport("sync starting...", true)
		for item, itemData := range n.LocalData {
			if itemData.PrimaryId == n.Id {
				for id, mailbox := range n.SystemMailboxes {
					if id == n.Id {
						continue
					}

					n.Wg.Add(1)
					mailbox <- shared.Message{
						From: n.Id,
						Op: shared.Operation{
							Action: "sync",
							NodeId: n.Id,
							Item:   item,
							Value:  itemData.Value,
						},
						Type: shared.SYNC,
					}
				}
			}
		}

	case "r":
		value := n.LocalData[op.Item].Value
		n.MakeReport("Read: "+op.Item+" = "+strconv.Itoa(value), false)

	case "w":
		n.MakeReport(action+" for "+op.Item+" = "+strconv.Itoa(op.Value), true)
		primaryId := n.LocalData[op.Item].PrimaryId
		if primaryId == n.Id {
			n.LocalData[op.Item] = ItemData{op.Value, primaryId}
		} else {
			n.Wg.Add(1)
			n.SystemMailboxes[primaryId] <- shared.Message{
				From: n.Id,
				Op:   shared.Operation{Action: "REQ", NodeId: n.Id, Item: op.Item, Value: op.Value},
				Type: shared.REQ,
			}
		}

	default:
		n.MakeReport("Action type not known: "+action, false)
	}
}

func (n *Node) Start() {
	n.MakeReport("I'm up", false)
	n.Wg.Done()

	for message := range n.Mailbox {
		switch message.Type {
		case shared.OP:
			n.TreatOp(message.Op)
			n.MakeReport("DONE", true)
			n.Wg.Done()

		case shared.ACK:
			n.MakeReport("recv ACK, i'm primary", true)
			n.LocalData[message.Op.Item] = ItemData{message.Op.Value, n.Id}
			n.Wg.Done()

		case shared.REQ:
			n.MakeReport("recv REQ from "+strconv.Itoa(message.From), true)
			primaryId := n.LocalData[message.Op.Item].PrimaryId
			if primaryId != n.Id {
				n.MakeReport("Redirecting", true)
				n.SystemMailboxes[primaryId] <- message
				continue
			}

			n.LocalData[message.Op.Item] = ItemData{n.LocalData[message.Op.Item].Value, message.From}
			n.SystemMailboxes[message.From] <- shared.Message{
				From: n.Id,
				Op:   message.Op,
				Type: shared.ACK,
			}

		case shared.SYNC:
			item := message.Op.Item
			itemData := ItemData{message.Op.Value, message.Op.NodeId}
			n.MakeReport("recv SYNC for "+item+"="+strconv.Itoa(message.Op.Value)+" from "+strconv.Itoa(message.Op.NodeId), true)
			n.LocalData[item] = itemData
			n.SystemMailboxes[message.From] <- shared.Message{
				From: n.Id,
				Op:   message.Op,
				Type: shared.SYNC_ACK,
			}

		case shared.SYNC_ACK:
			n.MakeReport("recv SYNC_ACK from "+strconv.Itoa(message.From)+" for "+message.Op.Item, true)
			n.Wg.Done()
		}
	}
}

func SendOps(ops []shared.Operation, reports chan string, wg *sync.WaitGroup, nodes []Node) {
	me := "\n[ MAIN ]:"
	for _, op := range ops {
		message := shared.Message{
			From: -1,
			Op:   op,
			Type: shared.OP,
		}

		action := strings.ToLower(op.Action)
		switch action {
		case "sync":
			reports <- me + " start sync"
			wg.Add(len(nodes))
			for _, node := range nodes {
				node.Mailbox <- message
			}

		case "w":
			reports <- me + " Send to " + strconv.Itoa(op.NodeId) + ": " + op.Action + " - " + op.Item + " = " + strconv.Itoa(op.Value)
			wg.Add(1)
			nodes[op.NodeId].Mailbox <- message

		case "r":
			reports <- me + " Send to " + strconv.Itoa(op.NodeId) + ": " + op.Action + " - " + op.Item
			wg.Add(1)
			nodes[op.NodeId].Mailbox <- message

		default:
			reports <- me + " Action not supported " + op.Action
		}

		wg.Wait()
	}

	close(reports)
}

var debug = false

func main() {
	var wg sync.WaitGroup
	reports := make(chan string, 64)

	// read n & ops
	n, ops, err := shared.ReadInput()
	if err != nil {
		panic(err)
	}
	fmt.Println("debug is", debug)

	// init nodes
	nodes := MakeNodes(n, len(ops), reports, &wg)

	// start the nodes
	wg.Add(len(nodes))
	for _, node := range nodes {
		go node.Start()
	}
	wg.Wait()

	// send the ops
	go SendOps(ops, reports, &wg, nodes)

	// start reporting
	for report := range reports {
		fmt.Println(report)
	}
}

func MakeNodes(n int, m int, reports chan string, wg *sync.WaitGroup) []Node {
	channels := make([]chan shared.Message, n)
	for i := range n {
		channels[i] = make(chan shared.Message, n*m)
	}

	nodes := make([]Node, n)
	for i := range n {
		nodes[i] = Node{
			Id:              i,
			LocalData:       make(shared.Storage[ItemData]),
			Mailbox:         channels[i],
			SystemMailboxes: channels,
			Report:          reports,
			Wg:              wg,
		}
	}
	return nodes
}
