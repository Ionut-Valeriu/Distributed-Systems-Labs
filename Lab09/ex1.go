package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

type OperationType int

const (
	NOOP OperationType = iota
	INS
	DEL
	READ
	SYNC
	SERVER_INS
	SERVER_DEL
)

type Operation struct {
	Type OperationType
	Id   int
	Pos  int
	Char rune
}

type NodeStruct struct {
	Id       int
	MyString string
	Mailbox  chan Operation
	Wg       *sync.WaitGroup
	OpBuffer []Operation
	Server   *ServerStruct
}

func (n *NodeStruct) Run() {
	me := "[Node " + strconv.Itoa(n.Id) + "]: "
	fmt.Println(me + "I'm up")
	n.Wg.Done()

	for op := range n.Mailbox {
		switch op.Type {
		case INS:
			n.OpBuffer = append(n.OpBuffer, op)
			n.MyString = Ins(n.MyString, op.Pos, op.Char)

			n.Wg.Done()

		case DEL:
			n.OpBuffer = append(n.OpBuffer, op)
			n.MyString = Del(n.MyString, op.Pos)
			n.Wg.Done()

		case READ:
			fmt.Println(me + n.MyString)
			n.Wg.Done()

		case SERVER_INS, SERVER_DEL:
			if op.Type == SERVER_INS {
				op.Type = INS
			} else {
				op.Type = DEL
			}

			for i, localOp := range n.OpBuffer {
				n.OpBuffer[i] = IT(localOp, op)
				op = IT(op, localOp)
			}

			if op.Type == INS {
				n.MyString = Ins(n.MyString, op.Pos, op.Char)
			} else if op.Type == DEL {
				n.MyString = Del(n.MyString, op.Pos)
			}

			n.Wg.Done()

		case SYNC:
			for _, op := range n.OpBuffer {
				n.Server.Mailbox <- op
			}
			n.OpBuffer = nil
			n.Server.Mailbox <- Operation{Type: SYNC, Id: n.Id}
		}
	}
}

func IT(op1 Operation, op2 Operation) Operation {
	if op1.Type == INS {
		if op2.Type == INS && (op2.Pos < op1.Pos || op2.Pos == op1.Pos && op2.Id < op1.Id) {
			op1.Pos++
		} else if op2.Type == DEL && op2.Pos < op1.Pos {
			op1.Pos--
		}
	} else if op1.Type == DEL {
		if op2.Type == INS && op2.Pos <= op1.Pos {
			op1.Pos++
		} else if op2.Type == DEL {
			if op2.Pos < op1.Pos {
				op1.Pos--
			} else if op2.Pos == op1.Pos {
				op1.Type = NOOP
			}
		}
	}

	return op1
}

func Ins(str string, pos int, char rune) string {
	runes := []rune(str)

	runes = append(runes, 0)
	copy(runes[pos+1:], runes[pos:])
	runes[pos] = char

	return string(runes)
}

func Del(str string, pos int) string {
	runes := []rune(str)

	copy(runes[pos:], runes[pos+1:])
	runes = runes[:len(runes)-1]

	return string(runes)
}

type ServerStruct struct {
	MyString string
	Mailbox  chan Operation
	ServerWg *sync.WaitGroup
	Nodes    []*NodeStruct
	NodesWg  *sync.WaitGroup
}

func (s *ServerStruct) Run() {
	me := "[Server]: "
	fmt.Println(me + "I'm up.")
	s.ServerWg.Done()

	for range s.Mailbox {
		fmt.Println(me + "SYNC")

		for _, node := range s.Nodes {
			node.Mailbox <- Operation{
				Type: SYNC,
			}
			// get the operation
			for op := range s.Mailbox {
				// sync is signal for ending
				if op.Type == SYNC {
					break
				}

				// apply the operation
				switch op.Type {
				case INS:
					s.MyString = Ins(s.MyString, op.Pos, op.Char)
					op.Type = SERVER_INS
				case DEL:
					s.MyString = Del(s.MyString, op.Pos)
					op.Type = SERVER_DEL
				default:
					continue
				}

				// bCast the operation
				s.NodesWg.Add(len(s.Nodes) - 1)
				for _, bCastNode := range s.Nodes {
					if bCastNode.Id == op.Id {
						continue
					}
					bCastNode.Mailbox <- op
				}
				s.NodesWg.Wait()
			}
		}

		s.ServerWg.Done()
	}
}

func main() {
	n, ops, err := ReadInput()
	if err != nil {
		panic(err)
	}

	var nodesWg sync.WaitGroup
	var serverWg sync.WaitGroup
	var nodes []*NodeStruct
	var server ServerStruct

	server = ServerStruct{
		MyString: "",
		Mailbox:  make(chan Operation),
		ServerWg: &serverWg,
		NodesWg:  &nodesWg,
	}
	nodes = MakeNodes(n, len(ops), &server, &nodesWg)
	server.Nodes = nodes

	nodesWg.Add(len(nodes))
	for _, node := range nodes {
		go node.Run()
	}
	nodesWg.Wait()

	serverWg.Add(1)
	go server.Run()
	serverWg.Wait()

	sendOps(ops, nodes, &nodesWg, &server, &serverWg)
}

func ReadInput() (int, []Operation, error) {
	// read filename from stdin
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		return 0, nil, fmt.Errorf("failed to read filename from stdin")
	}
	fileName := strings.TrimSpace(scanner.Text())

	file, err := os.Open(fileName)
	if err != nil {
		return 0, nil, fmt.Errorf("open %q: %w", fileName, err)
	}
	defer file.Close()

	// open scanner in file
	scanner = bufio.NewScanner(file)
	if !scanner.Scan() {
		return 0, nil, fmt.Errorf("empty input file %q", fileName)
	}

	var n, m int
	if _, err = fmt.Sscan(scanner.Text(), &n, &m); err != nil {
		return 0, nil, fmt.Errorf("parse header (n m): %w", err)
	}
	if n <= 0 || m <= 0 {
		return 0, nil, fmt.Errorf("invalid header values: n=%d, m=%d", n, m)
	}

	ops, err := parseOps(scanner, m)
	if err != nil {
		return 0, nil, err
	}
	return n, ops, nil
}

func parseOps(scanner *bufio.Scanner, m int) ([]Operation, error) {
	ops := make([]Operation, 0, m)
	for lineNum := 2; scanner.Scan(); lineNum++ {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}

		op := Operation{Type: stringToOperationType(fields[0])}

		if len(fields) >= 2 {
			var err error
			op.Id, err = strconv.Atoi(fields[1])
			if err != nil {
				return nil, fmt.Errorf("line %d: invalid node id %q: %w", lineNum, fields[1], err)
			}
		}

		if len(fields) >= 3 {
			var err error
			op.Pos, err = strconv.Atoi(fields[2])
			if err != nil {
				return nil, fmt.Errorf("line %d: invalid node id %q: %w", lineNum, fields[1], err)
			}
		}

		if len(fields) >= 4 {
			runes := []rune(fields[3])
			if len(runes) != 1 {
				return nil, fmt.Errorf("line %d: invalid char %q: expected a single character", lineNum, fields[3])
			}
			op.Char = runes[0]
		}

		ops = append(ops, op)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan operations: %w", err)
	}
	return ops, nil
}

func stringToOperationType(s string) OperationType {
	s = strings.ToUpper(s)
	switch s {
	case "INS":
		return INS
	case "DEL":
		return DEL
	case "READ":
		return READ
	case "SYNC":
		return SYNC
	default:
		return -1
	}
}

func MakeNodes(n int, m int, server *ServerStruct, wg *sync.WaitGroup) []*NodeStruct {
	nodes := make([]*NodeStruct, n)
	for i := range n {
		nodes[i] = &NodeStruct{
			Id:       i,
			MyString: "",
			Mailbox:  make(chan Operation, m),
			Wg:       wg,
			OpBuffer: make([]Operation, 0),
			Server:   server,
		}
	}
	return nodes
}

func sendOps(ops []Operation, nodes []*NodeStruct, nodesWg *sync.WaitGroup, server *ServerStruct, serverWg *sync.WaitGroup) {
	for _, op := range ops {
		if op.Type == SYNC {
			serverWg.Add(1)
			server.Mailbox <- op
			serverWg.Wait()
		} else {
			nodesWg.Add(1)
			nodes[op.Id].Mailbox <- op
			nodesWg.Wait()
		}
	}
}
