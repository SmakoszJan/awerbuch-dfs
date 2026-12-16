package main

import (
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DISCOVER = 0
	VISITED  = 1
	ACK      = 2
	RETURN   = 3
	STOP     = 4
)

type Message struct {
	Type     int
	SenderID int
}

type Node struct {
	ID          int
	Father      int
	Inbox       chan Message
	Neighbors   map[int]chan Message
	Unvisited   []int
	PendingAcks int
	/// Not actually needed by the algorithm, we use it to propagate STOP
	Children      []int
	TotalMessages *int64
}

func SwapRemoveArr(arr []int, value int) []int {
	for i, v := range arr {
		if v == value {
			arr[i] = arr[len(arr)-1]
			return arr[:len(arr)-1]
		}
	}
	return arr
}

func MsgTypeToStr(msgType int) string {
	switch msgType {
	case DISCOVER:
		return "DISCOVER"
	case VISITED:
		return "VISITED"
	case ACK:
		return "ACK"
	case RETURN:
		return "RETURN"
	case STOP:
		return "STOP"
	default:
		return "UNKNOWN"
	}
}

func (n *Node) RunNode(log bool, delay time.Duration) {
	for {
		time.Sleep(delay)

		msg, ok := <-n.Inbox
		if !ok {
			return
		}

		if log {
			fmt.Printf("[WĘZEŁ %d] Otrzymał %s od węzła %d\n", n.ID, MsgTypeToStr(msg.Type), msg.SenderID)
		}
		if msg.SenderID != n.ID {
			atomic.AddInt64(n.TotalMessages, 1)
		}

		switch msg.Type {
		case DISCOVER:
			n.Father = msg.SenderID
			n.Unvisited = SwapRemoveArr(n.Unvisited, msg.SenderID)
			if log {
				fmt.Printf("[WĘZEŁ %d] Ustawił ojca na węzeł %d\n", n.ID, n.Father)
			}

			n.PendingAcks = 0
			for neighborID, neighborChan := range n.Neighbors {
				if neighborID != n.Father {
					neighborChan <- Message{Type: VISITED, SenderID: n.ID}
					n.PendingAcks++
				}
			}

			if n.PendingAcks == 0 {
				if log {
					fmt.Printf("[WĘZEŁ %d] Nie ma nieodwiedzonych sąsiadów: wysyła RETURN do siebie\n", n.ID)
				}
				n.Inbox <- Message{Type: RETURN, SenderID: n.ID}
			}
		case VISITED:
			n.Unvisited = SwapRemoveArr(n.Unvisited, msg.SenderID)
			if log {
				fmt.Printf("[WĘZEŁ %d] Usunął węzeł %d z listy nieodwiedzonych\n", n.ID, msg.SenderID)
			}

			n.Neighbors[msg.SenderID] <- Message{Type: ACK, SenderID: n.ID}
		case ACK:
			n.PendingAcks--
			if n.PendingAcks == 0 {
				if log {
					fmt.Printf("[WĘZEŁ %d] Otrzymał wszystkie ACK. Wysyła RETURN do siebie.\n", n.ID)
				}

				n.Inbox <- Message{Type: RETURN, SenderID: n.ID}
			}
		case RETURN:
			if len(n.Unvisited) == 0 {
				if n.Father == n.ID {
					if log {
						fmt.Printf("[WĘZEŁ %d] Jest korzeniem i nie ma więcej nieodwiedzonych sąsiadów: wysyła STOP do siebie\n", n.ID)
					}
					n.Inbox <- Message{Type: STOP, SenderID: n.ID}
				} else {
					if log {
						fmt.Printf("[WĘZEŁ %d] Nie ma więcej nieodwiedzonych sąsiadów: wysyła RETURN do ojca (%d)\n", n.ID, n.Father)
					}
					n.Neighbors[n.Father] <- Message{Type: RETURN, SenderID: n.ID}
				}
			} else {
				if log {
					fmt.Printf("[WĘZEŁ %d] Wysyła DISCOVER do nieodwiedzonego sąsiada\n", n.ID)
				}

				nextNeighbor := n.Unvisited[len(n.Unvisited)-1]
				n.Children = append(n.Children, nextNeighbor)
				n.Unvisited = n.Unvisited[:len(n.Unvisited)-1]
				n.Neighbors[nextNeighbor] <- Message{Type: DISCOVER, SenderID: n.ID}
			}
		case STOP:
			if log {
				fmt.Printf("[WĘZEŁ %d] Rozsyła STOP i kończy działanie.\n", n.ID)
			}

			for _, childID := range n.Children {
				n.Neighbors[childID] <- Message{Type: STOP, SenderID: n.ID}
			}

			return
		}
	}
}

/// Graph on vertices indexed with 0..vertexCount()
type Graph struct {
	VertexCount int
	Neighbors   [][]int
}

func runSimulation(g Graph, log bool, useDelay bool) int64 {
	var totalMessages int64 = 0
	channels := make(map[int]chan Message, g.VertexCount)

	for i := range g.VertexCount {
		channels[i] = make(chan Message, 1)
	}

	nodeStates := make([]*Node, g.VertexCount)
	var wg sync.WaitGroup

	for i := range g.VertexCount {
		neighbors := make(map[int]chan Message)
		for _, neighborID := range g.Neighbors[i] {
			neighbors[neighborID] = channels[neighborID]
		}

		unvisited := make([]int, len(g.Neighbors[i]))
		copy(unvisited, g.Neighbors[i])

		// Shuffling isn't necessary, but it makes the simulation more interesting by randomizing the order of unvisited neighbors.
		rand.Shuffle(len(unvisited), func(i, j int) {
			unvisited[i], unvisited[j] = unvisited[j], unvisited[i]
		})

		nodeStates[i] = &Node{
			ID:            i,
			Father:        -1,
			Inbox:         channels[i],
			TotalMessages: &totalMessages,
			PendingAcks:   0,
			Neighbors:     neighbors,
			Unvisited:     unvisited,
		}

		var delay time.Duration
		if useDelay {
			delay = time.Duration(rand.Intn(10)) * time.Millisecond
		} else {
			delay = 0
		}

		wg.Add(1)
		go func(n *Node) {
			defer wg.Done()
			n.RunNode(log, delay)
		}(nodeStates[i])
	}

	// Pick a random node to init: we imitate a DISCOVER to self
	initNodeID := rand.Intn(g.VertexCount)
	if log {
		fmt.Printf("[WĘZEŁ %d] Inicjuje algorytm: wysyła DISCOVER do siebie\n", initNodeID)
	}
	nodeStates[initNodeID].Inbox <- Message{Type: DISCOVER, SenderID: initNodeID}

	wg.Wait()
	for i := range g.VertexCount {
		close(channels[i])
	}

	return atomic.LoadInt64(&totalMessages)
}

func bench() {
	vertices := []int{10, 50, 100, 500, 1000, 5000, 10000}

	for _, v := range vertices {
		var msgs int64 = 0
		for range 5 {
			g := RandGraph(v, v*(v-1)/4)
			msgs += runSimulation(g, false, false)
		}

		fmt.Printf("|V| = %d, |E| = %d: %f wiadomości\n", v, v*(v-1)/4, float64(msgs))
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "--bench" {
		bench()
		return
	}

	// Domyślnie każdy odbiór wiadomości obarczony jest losowym opóźnieniem, aby zapewnić losową kolejność wykonania.
	// W praktyce istotnie spowalnia to program.
	vertexCount := 100
	edgeCount := 1000
	log := true
	useDelay := true
	messages := runSimulation(RandGraph(vertexCount, edgeCount), log, useDelay)

	fmt.Printf("Algorytm zakończony. Wysłano %d wiadomości.\n", messages)
}

func RandGraph(vertexCount int, edgeCount int) Graph {
	g := Graph{
		VertexCount: vertexCount,
		Neighbors:   make([][]int, vertexCount),
	}
	if vertexCount <= 1 {
		return g
	}

	// Clamp to the range where a simple connected graph exists.
	maxEdges := vertexCount * (vertexCount - 1) / 2
	if edgeCount < vertexCount-1 {
		edgeCount = vertexCount - 1
	}
	if edgeCount > maxEdges {
		edgeCount = maxEdges
	}

	type edge struct{ a, b int }
	seen := make(map[edge]bool)

	addEdge := func(u, v int) bool {
		if u > v {
			u, v = v, u
		}
		if u == v || seen[edge{u, v}] {
			return false
		}
		seen[edge{u, v}] = true
		g.Neighbors[u] = append(g.Neighbors[u], v)
		g.Neighbors[v] = append(g.Neighbors[v], u)
		return true
	}

	// Random spanning tree: connect each vertex to a random earlier one.
	for i := 1; i < vertexCount; i++ {
		addEdge(i, rand.Intn(i))
	}

	// Add random extra edges until we reach edgeCount.
	for count := vertexCount - 1; count < edgeCount; {
		if addEdge(rand.Intn(vertexCount), rand.Intn(vertexCount)) {
			count++
		}
	}

	return g
}

func StarGraph(vertexCount int) Graph {
	g := Graph{
		VertexCount: vertexCount,
		Neighbors:   make([][]int, vertexCount),
	}

	for i := range vertexCount - 1 {
		g.Neighbors[i+1] = append(g.Neighbors[i+1], 0)
		g.Neighbors[0] = append(g.Neighbors[0], i+1)
	}

	return g
}

func CompleteGraph(vertexCount int) Graph {
	g := Graph{
		VertexCount: vertexCount,
		Neighbors:   make([][]int, vertexCount),
	}

	for i := range g.Neighbors {
		g.Neighbors[i] = make([]int, 0, vertexCount-1)
	}

	for i := range vertexCount {
		for j := range vertexCount {
			if i != j {
				g.Neighbors[i] = append(g.Neighbors[i], j)
			}
		}
	}

	return g
}
