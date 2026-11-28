package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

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

type Storage map[string]int

type Node struct {
	Id            int
	LocalData     Storage
	IsPrimary     bool
	Actions       chan Operation
	MyMessages    chan Message
	OtherMessages []chan Message
	PendingACK    *sync.WaitGroup
	Report        chan string
	Wg            *sync.WaitGroup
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
		if msg.Type == REQ {
			n.MakeReport("REQ recv from "+strconv.Itoa(msg.From), true)
			n.WriteAction(msg.Action)

			// send ack
			n.MakeReport("Send ACK to "+strconv.Itoa(msg.From), true)
			n.OtherMessages[msg.From] <- Message{
				From:   n.Id,
				Action: msg.Action,
				Type:   ACK,
			}
		} else {
			n.MyMessages <- msg
		}
	}
}

func (n *Node) TreatACK() {
	for msg := range n.MyMessages {
		if msg.Type == REQ {
			n.MyMessages <- msg
		} else {
			n.MakeReport("ACK recv from "+strconv.Itoa(msg.From), true)
			n.PendingACK.Done()
		}
	}
}

func (n *Node) TreatAction(action Operation) {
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

func (n *Node) ReadAction(action Operation) {
	value := n.LocalData[action.Item]
	n.MakeReport("Read: "+action.Item+" = "+strconv.Itoa(value), false)
}

func (n *Node) RequestWriteAction(action Operation) {
	n.MakeReport("Fwd to primary node", true)

	n.PendingACK.Add(1)
	n.OtherMessages[0] <- Message{
		From:   n.Id,
		Action: action,
		Type:   REQ,
	}
	n.PendingACK.Wait()
}

func (n *Node) WriteAction(action Operation) {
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
			other <- Message{
				From:   n.Id,
				Action: action,
				Type:   REQ,
			}
		}

		n.PendingACK.Wait()
		n.MakeReport("All nodes are up to date", true)
	}
}

func SendOps(ops []Operation, reports chan string, wg *sync.WaitGroup, nodes []Node, parallel bool) {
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

	// read n & m
	n, m, scanner, file := readFile()
	if scanner == nil || file == nil {
		panic("scanner or file is nil")
	}
	fmt.Println("debug is", debug)

	// init nodes
	nodes := makeNodes(n, m, reports, &wg)
	if nodes == nil {
		panic("nodes is nil")
	}

	// init ops
	ops := makeOps(scanner, file)
	if ops == nil {
		panic("ops is nil")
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

func readFile() (int, int, *bufio.Scanner, *os.File) {
	// read filename
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		return 0, 0, nil, nil
	}
	fileName := strings.TrimSpace(scanner.Text())

	// open file
	file, err := os.Open(fileName)
	if err != nil {
		fmt.Println("File not found")
		return 0, 0, nil, nil
	}

	// open scanner in file
	scanner = bufio.NewScanner(file)
	if !scanner.Scan() {
		return 0, 0, nil, nil
	}

	// read nr of nodes + nr of ops
	var n, m int
	_, err = fmt.Sscan(scanner.Text(), &n, &m)
	if err != nil {
		return 0, 0, nil, nil
	}

	return n, m, scanner, file
}

func makeNodes(n int, m int, reports chan string, wg *sync.WaitGroup) []Node {
	channels := make([]chan Message, n)
	nodes := make([]Node, 0)
	for i := range n {
		channels[i] = make(chan Message, 2*m)
		newNode := Node{
			Id:            i,
			LocalData:     make(Storage),
			IsPrimary:     false,
			Actions:       make(chan Operation, m),
			MyMessages:    channels[i],
			OtherMessages: channels,
			PendingACK:    &sync.WaitGroup{},
			Report:        reports,
			Wg:            wg,
		}
		nodes = append(nodes, newNode)
	}
	channels[0] = make(chan Message, n*m)
	nodes[0].MyMessages = channels[0]
	nodes[0].IsPrimary = true
	return nodes
}

func makeOps(scanner *bufio.Scanner, file *os.File) []Operation {
	defer file.Close()
	ops := make([]Operation, 0)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 3 {
			return nil
		}

		id, err := strconv.Atoi(fields[1])
		if err != nil {
			return nil
		}

		op := Operation{
			Action: fields[0],
			NodeId: id,
			Item:   fields[2],
		}
		if len(fields) >= 4 {
			value, err := strconv.Atoi(fields[3])
			if err != nil {
				return nil
			}
			op.Value = value
		}
		ops = append(ops, op)
	}
	return ops
}
