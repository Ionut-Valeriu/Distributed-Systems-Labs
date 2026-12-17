package main

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

type State int

const (
	S State = iota
	I
)

type Phase int

const (
	PUSH_PHASE Phase = iota
	UPDATE_PHASE
)

type Message struct {
	SenderID int
}

type Edge struct {
	U int
	V int
}

type Node struct {
	Id         int
	State      State
	Inbox      chan Message
	Neighbours []chan Message
	Control    chan Phase
	SentCount  int
	PhaseWg    *sync.WaitGroup
	StopWg     *sync.WaitGroup
}

var debug = true

func (n *Node) Run() {
	defer n.StopWg.Done()

	for phase := range n.Control {
		switch phase {
		case PUSH_PHASE:
			if n.State == I && len(n.Neighbours) > 0 {
				idx := rand.Intn(len(n.Neighbours))
				n.Neighbours[idx] <- Message{SenderID: n.Id}
				n.SentCount++
			}
			n.PhaseWg.Done()

		case UPDATE_PHASE:
			n.DrainInbox()
			n.PhaseWg.Done()
		}
	}
}

func (n *Node) DrainInbox() {
	for {
		select {
		case msg := <-n.Inbox:
			if debug && n.State == S {
				fmt.Printf("[Node %d]: infected by %d\n", n.Id, msg.SenderID)
			}
			n.State = I
		default:
			return
		}
	}
}

func main() {
	n, s, edges, err := ReadInput()
	if err != nil {
		panic(err)
	}

	var phaseWg sync.WaitGroup
	var stopWg sync.WaitGroup

	nodes := MakeNodes(n, s, edges, &phaseWg, &stopWg)

	stopWg.Add(len(nodes))
	for _, node := range nodes {
		go node.Run()
	}

	rounds := 0
	for !AllInfected(nodes) {
		rounds++
		if debug {
			fmt.Printf("--- Round %d ---\n", rounds)
		}

		// Nodurile infectate trimit Push unui vecin aleator
		phaseWg.Add(len(nodes))
		for _, node := range nodes {
			node.Control <- PUSH_PHASE
		}
		phaseWg.Wait()

		// Nodurile care au primit mesaj devin infectate
		phaseWg.Add(len(nodes))
		for _, node := range nodes {
			node.Control <- UPDATE_PHASE
		}
		phaseWg.Wait()
	}

	for _, node := range nodes {
		close(node.Control)
	}
	stopWg.Wait()

	totalMessages := 0
	for _, node := range nodes {
		totalMessages += node.SentCount
	}

	fmt.Println(rounds)
	fmt.Println(totalMessages)
}

func AllInfected(nodes []*Node) bool {
	for _, node := range nodes {
		if node.State != I {
			return false
		}
	}
	return true
}

func MakeNodes(n int, s int, edges []Edge, phaseWg *sync.WaitGroup, stopWg *sync.WaitGroup) []*Node {
	nodes := make([]*Node, n)
	bufSize := max(len(edges)*2, n, 1)

	for i := range n {
		state := S
		if i == s {
			state = I
		}
		nodes[i] = &Node{
			Id:         i,
			State:      state,
			Inbox:      make(chan Message, bufSize),
			Neighbours: make([]chan Message, 0),
			Control:    make(chan Phase, 1),
			PhaseWg:    phaseWg,
			StopWg:     stopWg,
		}
	}

	for _, e := range edges {
		if e.U == e.V {
			nodes[e.U].Neighbours = append(nodes[e.U].Neighbours, nodes[e.V].Inbox)
			continue
		}
		nodes[e.U].Neighbours = append(nodes[e.U].Neighbours, nodes[e.V].Inbox)
		nodes[e.V].Neighbours = append(nodes[e.V].Neighbours, nodes[e.U].Inbox)
	}

	return nodes
}

func ReadInput() (int, int, []Edge, error) {
	var scanner *bufio.Scanner
	var file *os.File

	if len(os.Args) > 1 {
		f, err := openInputFile(os.Args[1])
		if err != nil {
			return 0, 0, nil, err
		}
		file = f
		defer file.Close()
		scanner = bufio.NewScanner(file)
		if !scanner.Scan() {
			return 0, 0, nil, fmt.Errorf("empty input file %q", os.Args[1])
		}
	} else {
		scanner = bufio.NewScanner(os.Stdin)
		if !scanner.Scan() {
			return 0, 0, nil, fmt.Errorf("failed to read input from stdin")
		}
	}

	firstLine := strings.TrimSpace(scanner.Text())
	var n, m, s int
	fields := strings.Fields(firstLine)
	parsedHeader := false

	if len(fields) == 3 {
		if _, err := fmt.Sscan(firstLine, &n, &m, &s); err == nil {
			parsedHeader = true
		}
	}

	if !parsedHeader {
		f, err := openInputFile(firstLine)
		if err != nil {
			return 0, 0, nil, err
		}
		defer f.Close()

		scanner = bufio.NewScanner(f)
		if !scanner.Scan() {
			return 0, 0, nil, fmt.Errorf("empty input file %q", firstLine)
		}
		if _, err = fmt.Sscan(scanner.Text(), &n, &m, &s); err != nil {
			return 0, 0, nil, fmt.Errorf("parse header (n m s): %w", err)
		}
	}

	if n <= 0 || m < 0 || s < 0 || s >= n {
		return 0, 0, nil, fmt.Errorf("invalid header values: n=%d, m=%d, s=%d", n, m, s)
	}

	edges, err := parseEdges(scanner, n, m)
	if err != nil {
		return 0, 0, nil, err
	}

	if !isReachableAll(n, s, edges) {
		return 0, 0, nil, fmt.Errorf("not all nodes are reachable from source node %d", s)
	}

	return n, s, edges, nil
}

func openInputFile(fileName string) (*os.File, error) {
	f, err := os.Open(fileName)
	if err == nil {
		return f, nil
	}
	altPath := filepath.Join("Lab10", fileName)
	if fAlt, altErr := os.Open(altPath); altErr == nil {
		return fAlt, nil
	}
	return nil, fmt.Errorf("open %q: %w", fileName, err)
}

func parseEdges(scanner *bufio.Scanner, n int, m int) ([]Edge, error) {
	edges := make([]Edge, 0, m)
	for lineNum := 2; len(edges) < m && scanner.Scan(); lineNum++ {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}
		if len(fields) < 2 {
			return nil, fmt.Errorf("line %d: expected two node IDs (u v)", lineNum)
		}

		u, err := strconv.Atoi(fields[0])
		if err != nil || u < 0 || u >= n {
			return nil, fmt.Errorf("line %d: invalid node id %q", lineNum, fields[0])
		}

		v, err := strconv.Atoi(fields[1])
		if err != nil || v < 0 || v >= n {
			return nil, fmt.Errorf("line %d: invalid node id %q", lineNum, fields[1])
		}

		edges = append(edges, Edge{U: u, V: v})
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan edges: %w", err)
	}
	if len(edges) != m {
		return nil, fmt.Errorf("expected %d edges, got %d", m, len(edges))
	}

	return edges, nil
}

func isReachableAll(n int, s int, edges []Edge) bool {
	adj := make([][]int, n)
	for _, e := range edges {
		adj[e.U] = append(adj[e.U], e.V)
		adj[e.V] = append(adj[e.V], e.U)
	}

	visited := make([]bool, n)
	visited[s] = true
	queue := []int{s}
	count := 1

	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		for _, v := range adj[u] {
			if !visited[v] {
				visited[v] = true
				count++
				queue = append(queue, v)
			}
		}
	}

	return count == n
}
