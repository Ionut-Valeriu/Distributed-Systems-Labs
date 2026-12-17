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

const eps = 1e-4

type MessageType int

const (
	TRIGGER MessageType = iota
	PUSH
	PULL
)

type Message struct {
	Type    MessageType
	From    int
	Value   float64
	ReplyTo chan Message
}

type Edge struct {
	U int
	V int
}

type Node struct {
	Id         int
	Value      float64
	Inbox      chan Message
	Reply      chan Message
	Neighbours []chan Message
	IterWg     *sync.WaitGroup
	StopWg     *sync.WaitGroup
}

var debug = true

func (n *Node) Run() {
	defer n.StopWg.Done()

	for msg := range n.Inbox {
		switch msg.Type {
		case TRIGGER:
			if len(n.Neighbours) > 0 {
				target := n.Neighbours[rand.Intn(len(n.Neighbours))]
				target <- Message{
					Type:    PUSH,
					From:    n.Id,
					Value:   n.Value,
					ReplyTo: n.Reply,
				}

				reply := <-n.Reply
				oldVal := n.Value
				n.Value = (oldVal + reply.Value) / 2.0

				if debug {
					fmt.Printf("Push-Pull (%d, %d): (%.4f + %.4f) / 2 = %.4f\n",
						n.Id, reply.From, oldVal, reply.Value, n.Value)
				}
			}
			n.IterWg.Done()

		case PUSH:
			oldVal := n.Value
			n.Value = (msg.Value + oldVal) / 2.0
			msg.ReplyTo <- Message{
				Type:  PULL,
				From:  n.Id,
				Value: oldVal,
			}
		}
	}
}

func main() {
	n, k, values, edges, err := ReadInput()
	if err != nil {
		panic(err)
	}

	var iterWg sync.WaitGroup
	var stopWg sync.WaitGroup

	nodes := MakeNodes(n, values, edges, &iterWg, &stopWg)

	stopWg.Add(len(nodes))
	for _, node := range nodes {
		go node.Run()
	}

	activeNodes := make([]int, 0, n)
	for i, node := range nodes {
		if len(node.Neighbours) > 0 {
			activeNodes = append(activeNodes, i)
		}
	}

	if len(activeNodes) > 0 {
		for range k {
			chosen := activeNodes[rand.Intn(len(activeNodes))]
			iterWg.Add(1)
			nodes[chosen].Inbox <- Message{Type: TRIGGER}
			iterWg.Wait()
		}
	}

	for _, node := range nodes {
		close(node.Inbox)
	}
	stopWg.Wait()

	minVal, maxVal := nodes[0].Value, nodes[0].Value
	sum := 0.0
	for _, node := range nodes {
		if node.Value < minVal {
			minVal = node.Value
		}
		if node.Value > maxVal {
			maxVal = node.Value
		}
		sum += node.Value
	}

	if maxVal-minVal <= eps {
		avg := sum / float64(len(nodes))
		fmt.Printf("Consens: %.4f\n", avg)
	} else {
		for i, node := range nodes {
			if i > 0 {
				fmt.Print(" ")
			}
			fmt.Printf("%.4f", node.Value)
		}
		fmt.Println()
	}
}

func MakeNodes(n int, values []float64, edges []Edge, iterWg *sync.WaitGroup, stopWg *sync.WaitGroup) []*Node {
	nodes := make([]*Node, n)
	for i := range n {
		nodes[i] = &Node{
			Id:         i,
			Value:      values[i],
			Inbox:      make(chan Message, 2),
			Reply:      make(chan Message, 1),
			Neighbours: make([]chan Message, 0),
			IterWg:     iterWg,
			StopWg:     stopWg,
		}
	}

	for _, e := range edges {
		if e.U == e.V {
			continue
		}
		nodes[e.U].Neighbours = append(nodes[e.U].Neighbours, nodes[e.V].Inbox)
		nodes[e.V].Neighbours = append(nodes[e.V].Neighbours, nodes[e.U].Inbox)
	}

	return nodes
}

func ReadInput() (int, int, []float64, []Edge, error) {
	var scanner *bufio.Scanner

	if len(os.Args) > 1 {
		f, err := openInputFile(os.Args[1])
		if err != nil {
			return 0, 0, nil, nil, err
		}
		defer f.Close()
		scanner = newLargeScanner(f)
		if !scanner.Scan() {
			return 0, 0, nil, nil, fmt.Errorf("empty input file %q", os.Args[1])
		}
	} else {
		scanner = newLargeScanner(os.Stdin)
		if !scanner.Scan() {
			return 0, 0, nil, nil, fmt.Errorf("failed to read input from stdin")
		}
	}

	firstLine := strings.TrimSpace(scanner.Text())
	var n, m, k int
	fields := strings.Fields(firstLine)
	parsedHeader := false

	if len(fields) == 3 {
		if _, err := fmt.Sscan(firstLine, &n, &m, &k); err == nil {
			parsedHeader = true
		}
	}

	if !parsedHeader {
		f, err := openInputFile(firstLine)
		if err != nil {
			return 0, 0, nil, nil, err
		}
		defer f.Close()

		scanner = newLargeScanner(f)
		if !scanner.Scan() {
			return 0, 0, nil, nil, fmt.Errorf("empty input file %q", firstLine)
		}
		if _, err = fmt.Sscan(scanner.Text(), &n, &m, &k); err != nil {
			return 0, 0, nil, nil, fmt.Errorf("parse header (n m k): %w", err)
		}
	}

	if n <= 0 || m < 0 || k < 0 {
		return 0, 0, nil, nil, fmt.Errorf("invalid header values: n=%d, m=%d, k=%d", n, m, k)
	}

	values, err := parseValues(scanner, n)
	if err != nil {
		return 0, 0, nil, nil, err
	}

	edges, err := parseEdges(scanner, n, m)
	if err != nil {
		return 0, 0, nil, nil, err
	}

	return n, k, values, edges, nil
}

func newLargeScanner(r *os.File) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	return s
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

func parseValues(scanner *bufio.Scanner, n int) ([]float64, error) {
	values := make([]float64, 0, n)
	for len(values) < n && scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}
		for _, f := range fields {
			val, err := strconv.ParseFloat(f, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid float value %q: %w", f, err)
			}
			values = append(values, val)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan initial values: %w", err)
	}
	if len(values) != n {
		return nil, fmt.Errorf("expected %d initial values, got %d", n, len(values))
	}

	return values, nil
}

func parseEdges(scanner *bufio.Scanner, n int, m int) ([]Edge, error) {
	edges := make([]Edge, 0, m)
	for lineNum := 3; len(edges) < m && scanner.Scan(); lineNum++ {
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
