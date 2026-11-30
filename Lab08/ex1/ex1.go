package main

import (
	"fmt"
	"lab08/shared"
	"strconv"
	"strings"
	"sync"
)

type Node struct {
	shared.Node[int]
}

func (n *Node) Announce() {
	if n.IsPrimary {
		n.MakeReport("I'm primary", false)
	} else {
		n.MakeReport("I'm backup", false)
	}
	n.Wg.Done()
}

func (n *Node) MakeReport(msg string, forDebug bool) {
	if forDebug && !debug {
		return
	}
	me := ""
	if n.IsPrimary {
		me = "PRIM "
	} else {
		me = "Back "
	}
	n.Report <- "[" + me + strconv.Itoa(n.Id) + "]: " + msg
}

func (n *Node) Start() {
	n.Announce()
	go n.TreatMessages()

	for action := range n.Actions {
		n.TreatAction(action)
		n.MakeReport("DONE", true)
		n.Wg.Done()
	}
}

func (n *Node) TreatMessages() {
	go n.TreatACK()
	for msg := range n.MyMessages {
		if msg.Type == shared.REQ {
			n.MakeReport("REQ recv from "+strconv.Itoa(msg.From), true)
			n.WriteAction(msg.Action)

			// send ack
			n.MakeReport("Send ACK to "+strconv.Itoa(msg.From), true)
			n.OtherMessages[msg.From] <- shared.Message{
				From:   n.Id,
				Action: msg.Action,
				Type:   shared.ACK,
			}
		} else {
			n.MyMessages <- msg
		}
	}
}

func (n *Node) TreatACK() {
	for msg := range n.MyMessages {
		if msg.Type == shared.REQ {
			n.MyMessages <- msg
		} else {
			n.MakeReport("ACK recv from "+strconv.Itoa(msg.From), true)
			n.PendingACK.Done()
		}
	}
}

func (n *Node) TreatAction(action shared.Operation) {
	value := ""
	if strings.ToLower(action.Action) == "w" {
		value = " = " + strconv.Itoa(action.Value)
	}
	n.MakeReport(action.Action+" for "+action.Item+value, true)

	switch strings.ToLower(action.Action) {
	case "r":
		n.ReadAction(action)
	case "w":
		if n.IsPrimary {
			n.WriteAction(action)
		} else {
			n.RequestWriteAction(action)
		}
	default:
		n.MakeReport("Action type not known: "+action.Action, false)
	}
}

func (n *Node) ReadAction(action shared.Operation) {
	value := n.LocalData[action.Item]
	n.MakeReport("Read: "+action.Item+" = "+strconv.Itoa(value), false)
}

func (n *Node) RequestWriteAction(action shared.Operation) {
	n.MakeReport("Fwd to primary node", true)

	n.PendingACK.Add(1)
	n.OtherMessages[0] <- shared.Message{
		From:   n.Id,
		Action: action,
		Type:   shared.REQ,
	}
	n.PendingACK.Wait()
}

func (n *Node) WriteAction(action shared.Operation) {
	n.MakeReport("Write "+action.Item+" = "+strconv.Itoa(action.Value), true)
	n.LocalData[action.Item] = action.Value

	if n.IsPrimary { // Primary node needs to write and tell everybody to write too
		n.MakeReport("Send REQ to write to everybody else.", true)
		n.PendingACK.Add(len(n.OtherMessages) - 1)

		for id, other := range n.OtherMessages {
			if id == n.Id {
				continue
			}

			n.MakeReport("Send REQ to "+strconv.Itoa(id), true)
			other <- shared.Message{
				From:   n.Id,
				Action: action,
				Type:   shared.REQ,
			}
		}

		n.PendingACK.Wait()
		n.MakeReport("All nodes are up to date", true)
	}
}

func SendOps(ops []shared.Operation, reports chan string, wg *sync.WaitGroup, nodes []Node, parallel bool) {
	me := "\n[ MAIN ]:"
	for _, op := range ops {
		value := ""
		if strings.ToLower(op.Action) == "w" {
			value = " = " + strconv.Itoa(op.Value)
		}
		reports <- me + " Send to " + strconv.Itoa(op.NodeId) + ": " + op.Action + " - " + op.Item + value

		wg.Add(1)
		nodes[op.NodeId].Actions <- op
		if !parallel {
			wg.Wait()
		}
	}
	if parallel {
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
	baseNodes := shared.MakeNodes[int](n, len(ops), reports, &wg)
	nodes := make([]Node, len(baseNodes))
	for i, base := range baseNodes {
		nodes[i] = Node{Node: base}
	}

	// start the nodes
	wg.Add(len(nodes))
	for _, node := range nodes {
		go node.Start()
	}
	wg.Wait()

	// send the ops
	go SendOps(ops, reports, &wg, nodes, false)

	// start reporting
	for report := range reports {
		fmt.Println(report)
	}
}
