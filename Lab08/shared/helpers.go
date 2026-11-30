package shared

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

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

		op := Operation{Action: fields[0]}

		if len(fields) >= 3 {
			id, err := strconv.Atoi(fields[1])
			if err != nil {
				return nil, fmt.Errorf("line %d: invalid node id %q: %w", lineNum, fields[1], err)
			}
			op.NodeId = id
			op.Item = fields[2]
		}

		if len(fields) >= 4 {
			value, err := strconv.Atoi(fields[3])
			if err != nil {
				return nil, fmt.Errorf("line %d: invalid value %q: %w", lineNum, fields[3], err)
			}
			op.Value = value
		}

		ops = append(ops, op)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan operations: %w", err)
	}
	return ops, nil
}

func MakeNodes[T any](n int, m int, reports chan string, wg *sync.WaitGroup) []Node[T] {
	channels := make([]chan Message, n)
	for i := range n {
		bufSize := max(2*m, 1)
		if i == 0 {
			bufSize = max(n*m, 1)
		}
		channels[i] = make(chan Message, bufSize)
	}

	nodes := make([]Node[T], n)
	for i := range n {
		nodes[i] = Node[T]{
			Id:            i,
			LocalData:     make(Storage[T]),
			IsPrimary:     i == 0,
			Actions:       make(chan Operation, max(m, 1)),
			MyMessages:    channels[i],
			OtherMessages: channels,
			PendingACK:    &sync.WaitGroup{},
			Report:        reports,
			Wg:            wg,
		}
	}
	return nodes
}
