package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strings"
)

// State capures all program state over the entire simulation.
// Nodes capture per-node state, while Messages captures messages
// that have been transmitted by any node (it is basically the network).
type State struct {
	Nodes    []Node
	Messages map[Key]string
}

// Node holds all state that a single node needs to remember across the
// simulation. If each node was actually running on its own machine, this
// would be all of its state.
type Node struct {
	PromiseSequence int
	AcceptSequence  int
	AcceptValue     int

	// other per-node data should be added here
	ProposalNumber int
	TotalOkay      int

	// track received prepare responses
	ReceivedPrepareResponses map[int]bool

	PrepareConsensusAchieved bool
	AcceptYes                int
	AcceptedFrom             map[int]bool
	AC                       bool
	ReceivedAcceptResponse   map[int]bool

	TotalAcceptOkay         int
	AcceptConsensusAchieved bool

	// part 2
	AcceptedProposal  bool
	OldProposalNumber int
}

// The different message types that are transmitted across the network.
const (
	MsgPrepareRequest = iota
	MsgPrepareResponse
	MsgAcceptRequest
	MsgAcceptResponse
	MsgDecideRequest
)

// Key uniquely identifies a message on the network. The type of message,
// when it was sent, and its target node are enough to identify a
// specific message.
type Key struct {
	Type   int
	Time   int
	Target int
}

func main() {
	// show the line of source where a log message was generated.
	// use log.Printf, etc., to print debugging messages and this
	// will prefix them with info about where they were generated.
	//
	// log.Fatalf, etc., will print the message and then quit
	// the program.
	log.SetFlags(log.Lshortfile)

	// initialize the simulator state
	state := &State{Messages: make(map[Key]string)}

	// read input messages a line at a time from stdin
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Text()

		// trim comments
		if i := strings.Index(line, "//"); i >= 0 {
			line = line[:i]
		}

		// ignore empty/comment-only lines
		if len(strings.TrimSpace(line)) == 0 {
			continue
		}
		line += "\n"

		// try handling each message type. if a handler is
		// successful it returns true and processing stops,
		// but if it does not recognize the message it returns
		// false and this switch tries the next handler.
		//
		// uncomment these as you implement them
		switch {
		case state.TryInitialize(line):
		case state.TrySendPrepare(line):
		case state.TryDeliverPrepareRequest(line):
		case state.TryDeliverPrepareResponse(line):
		case state.TryDeliverAcceptRequest(line):
		case state.TryDeliverAcceptResponse(line):
		case state.TryDeliverDecideRequest(line):
		default:
			log.Fatalf("unknown line: %s", line)
		}
	}

	// the scanner could have ended because input ended, or there
	// could have been an error so we always check which it was
	if err := scanner.Err(); err != nil {
		log.Fatalf("scanner failure: %v", err)
	}
}

// TryInitialize handles messages of the form:
//
//	initialize 3 nodes
//
// It initilizes the per-node state and is called exactly once
// before any other message type.
func (s *State) TryInitialize(line string) bool {
	var size int
	n, err := fmt.Sscanf(line, "initialize %d nodes\n", &size)
	if err != nil || n != 1 {
		return false
	}
	// rest of implementation for this input goes here...
	if len(s.Nodes) != 0 {
		log.Fatalf("Error: can only initialize once")
	}

	if size < 3 {
		log.Fatalf("Error: must initialize at least 3 nodes")
	}
	if size > 9 {
		log.Fatalf("Error: must initialize less than 10 nodes")
	}
	for i := 1; i < size+1; i++ {
		s.Nodes = append(s.Nodes, Node{PromiseSequence: 5000 - 10 + i, ProposalNumber: 0})
	}
	fmt.Printf("--> initialized %d nodes\n", size)
	return true
}

// TrySendPrepare handles message of the form:
//
//	at 1001 send prepare request from 3
//
// It kicks off a proposer sequence at the given time and
// from the given node.
func (s *State) TrySendPrepare(line string) bool {
	var ts, me int
	n, err := fmt.Sscanf(line, "at %d send prepare request from %d\n", &ts, &me)
	if err != nil || n != 2 {
		return false
	}

	// rest of implementation for this input goes here...

	// must subtract 1 from node number because of 0 based indexing in slice
	// updates the sequence # by 10
	s.Nodes[me-1].PromiseSequence += 10

	node := s.Nodes[me-1]
	// initialize proposal number
	node.ProposalNumber = s.Nodes[me-1].PromiseSequence

	// reach out to each node sending the prepare request
	for target := 1; target <= len(s.Nodes); target++ {
		key := Key{
			Type:   MsgPrepareRequest,
			Time:   ts,
			Target: target,
		}
		message := fmt.Sprintf("Prepare proposal #%d from node %d\n", node.ProposalNumber, me)
		// message needs to be stored
		s.Messages[key] = message
	}
	// print confirmation to the termainal that the prepare request was sent

	fmt.Printf("--> sent prepare requests to all nodes from %d with sequence %d\n", me, node.ProposalNumber)

	// correct format for printed message below
	// --> sent prepare requests to all nodes from 3 with sequence 5003\n
	return true
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

func (s *State) TryDeliverPrepareRequest(line string) bool {
	var ts, me, past_ts int
	n, err := fmt.Sscanf(line, "at %d deliver prepare request message to %d from time %d\n", &ts, &me, &past_ts)
	if err != nil || n != 3 {
		return false
	}

	node := s.Nodes[me-1]

	// parse to find the accept value

	// iterate through the messages to find the one with the matching past_ts, target and key type
	for key, msg := range s.Messages {
		if key.Time == past_ts && key.Target == me && key.Type == MsgPrepareRequest {
			var proposalNumber int
			var senderNode int

			fmt.Sscanf(msg, "Prepare proposal #%d from node %d", &proposalNumber, &senderNode)

			for key1, msg1 := range s.Messages {
				if key1.Type == MsgAcceptRequest {
					var a, b, oldProposalNumber, c int
					fmt.Sscanf(msg1, "Accept response from sender %d value %d sequence %d sent to %d", &a, &b, &oldProposalNumber, &c)
					node.OldProposalNumber = oldProposalNumber
					return true
				}
			}

			if s.Nodes[me-1].AcceptedProposal {
				message := fmt.Sprintf("Prepare request from %d sequence %d sent to %d with value %d sequence %d", senderNode, proposalNumber, me, node.AcceptValue, node.OldProposalNumber)
				s.Messages[key] = message
				fmt.Printf("--> prepare request from %d sequence %d accepted by %d with value %d sequence %d\n", senderNode, proposalNumber, me, node.AcceptValue, node.OldProposalNumber)
			}

			// check if proposal number is greater than the promise sequence: n > np
			if proposalNumber >= node.PromiseSequence {
				// Accept the proposal
				node.PromiseSequence = proposalNumber
				s.Nodes[me-1].AcceptedProposal = true

				node.AcceptSequence = proposalNumber

				key := Key{
					Type:   MsgPrepareResponse,
					Time:   ts,
					Target: senderNode,
				}

				// Prepare the accept response message that is saved
				message := fmt.Sprintf("Prepare request from %d sequence %d sent to %d", senderNode, proposalNumber, me)

				// Store the accept response message
				s.Messages[key] = message
				// print output message
				fmt.Printf("--> prepare request from %d sequence %d accepted by %d with no value\n", senderNode, proposalNumber, me)

			} else {
				// Reject the proposal
				key := Key{
					Type:   MsgPrepareResponse,
					Time:   ts,
					Target: senderNode,
				}

				// Prepare the reject response message that is saved
				message := fmt.Sprintf("Prepare request from %d sequence %d sent to %d", me, proposalNumber, key.Target)
				// Store the reject response message
				s.Messages[key] = message
				// print reject message

				fmt.Printf("--> prepare request from %d sequence %d rejected by %d with no value\n", key.Target, proposalNumber, me)

			}

			return true
		}
	}

	log.Fatalf("Error: No matching prepare request found for time %d and node %d", past_ts, me)
	return false
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

func (s *State) TryDeliverPrepareResponse(line string) bool {
	var ts, currentNode, past_ts int
	n, err := fmt.Sscanf(line, "at %d deliver prepare response message to %d from time %d\n", &ts, &currentNode, &past_ts)
	if err != nil || n != 3 {
		return false
	}

	node := &s.Nodes[currentNode-1]
	halfOfNodes := float32(len(s.Nodes)) / 2

	for key, msg := range s.Messages {
		if key.Time != past_ts || key.Target != currentNode || key.Type != MsgPrepareResponse {
			continue
		}

		var senderNode, proposalNumber, nothing int
		fmt.Sscanf(msg, "Prepare request from %d sequence %d sent to %d", &nothing, &proposalNumber, &senderNode)

		// Ensure ReceivedPrepareResponses is initialized
		if node.ReceivedPrepareResponses == nil {
			node.ReceivedPrepareResponses = make(map[int]bool)
		}

		switch {
		case node.ReceivedPrepareResponses[senderNode]:
			fmt.Printf("--> prepare response from %d sequence %d ignored as a duplicate by %d\n", senderNode, proposalNumber, currentNode)

		default:
			node.ReceivedPrepareResponses[senderNode] = true
			node.TotalOkay++

			fmt.Printf("--> positive prepare response from %d sequence %d recorded by %d with no value\n", senderNode, proposalNumber, currentNode)

			if node.PrepareConsensusAchieved {
				fmt.Printf("--> valid prepare vote ignored by %d because round is already resolved\n", currentNode)
			}

			// If consensus was already reached, record the response but take no further action
			if node.AcceptValue != 0 {
				node.PrepareConsensusAchieved = true
				return true
			}

			responseKey := Key{
				Type:   MsgPrepareResponse,
				Time:   ts,
				Target: currentNode,
			}
			message := fmt.Sprintf("Prepare response (okay) from %d sequence %d send to %d", senderNode, proposalNumber, currentNode)
			s.Messages[responseKey] = message

			if float32(node.TotalOkay) > halfOfNodes {
				node.AcceptValue = 11111 * currentNode
				fmt.Printf("--> prepare round successful: %d proposing its own value %d\n", currentNode, node.AcceptValue)

				node.PrepareConsensusAchieved = true

				for i := range s.Nodes {
					acceptKey := Key{
						Type:   MsgAcceptRequest,
						Time:   ts,
						Target: i + 1,
					}
					acceptMessage := fmt.Sprintf("Accept request from sender %d value %d sequence %d sent to %d", currentNode, node.AcceptValue, proposalNumber, i+1)
					s.Messages[acceptKey] = acceptMessage
				}

				fmt.Printf("--> sent accept requests to all nodes from %d with value %d sequence %d\n", currentNode, node.AcceptValue, proposalNumber)
			}
		}
		return true
	}

	log.Fatalf("Error: No matching prepare response found for time %d and node %d", past_ts, currentNode)
	return false
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

func (s *State) TryDeliverAcceptRequest(line string) bool {
	// Parse the input line
	var ts, me, past_ts int
	n, err := fmt.Sscanf(line, "at %d deliver accept request message to %d from time %d\n", &ts, &me, &past_ts)
	if err != nil || n != 3 {
		return false
	}

	node := &s.Nodes[me-1]
	halfOfNodes := len(s.Nodes) / 2

	if node.AcceptedFrom == nil {
		node.AcceptedFrom = make(map[int]bool)
	}

	// Process the case where the prepare consensus has already been achieved

	for key, msg := range s.Messages {
		if key.Time == past_ts && key.Target == me && key.Type == MsgAcceptRequest {
			var senderNode, acceptValue, proposalNumber, currentNodeThrowaway int
			fmt.Sscanf(msg, "Accept request from sender %d value %d sequence %d sent to %d", &senderNode, &acceptValue, &proposalNumber, &currentNodeThrowaway)

			if node.AcceptedFrom[senderNode] && node.AC {
				fmt.Printf("--> prepare response from %d sequence %d ignored as a duplicate by %d\n", senderNode, proposalNumber, me)
			} else if acceptValue >= node.AcceptValue {
				// Accept the proposal
				node.AcceptValue = acceptValue
				key := Key{
					Type:   MsgAcceptResponse,
					Time:   ts,
					Target: senderNode,
				}

				// Prepare the accept response message
				message := fmt.Sprintf("Accept request (okay) value %d sequence %d accepted by %d", acceptValue, proposalNumber, me)
				node.AcceptedFrom[senderNode] = true

				node.AcceptYes++
				node.AcceptedFrom[senderNode] = true

				acceptedCount := 0
				for _, n := range s.Nodes {
					if n.AcceptedFrom[senderNode] {
						acceptedCount++
					}
				}

				// Store the accept response message
				s.Messages[key] = message
				// Print output message

				for i := range s.Nodes {
					acceptKey := Key{
						Type:   MsgAcceptRequest, // changed from MsgAcceptRequest
						Time:   ts,
						Target: i + 1,
					}
					acceptMessage := fmt.Sprintf("Accept response from sender %d value %d sequence %d sent to %d", me, node.AcceptValue, proposalNumber, i+1)
					s.Messages[acceptKey] = acceptMessage
				}

				fmt.Printf("--> accept request from %d with value %d sequence %d accepted by %d\n", senderNode, acceptValue, proposalNumber, me)

				// Check if consensus is achieved
				if acceptedCount > halfOfNodes && acceptedCount < len(s.Nodes) && !node.AC {
					fmt.Printf("--> note: consensus has been achieved\n")
					node.AC = true
				}
			} else {
				// Reject the proposal
				key := Key{
					Type:   MsgAcceptResponse,
					Time:   ts,
					Target: senderNode,
				}

				// Prepare the reject response message
				message := fmt.Sprintf("Accept request (rejected) value %d sequence %d rejected by %d", acceptValue, proposalNumber, me)
				// Store the reject response message
				s.Messages[key] = message
				// Print reject message
				fmt.Printf("--> accept request from %d with value %d sequence %d rejected by %d\n", senderNode, acceptValue, proposalNumber, me)

			}
			return true
		}
	}

	log.Fatalf("Error: No matching accept request found for time %d and node %d", past_ts, me)
	return false
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

func (s *State) TryDeliverAcceptResponse(line string) bool {
	// Parse input line
	var ts, me, past_ts int
	n, err := fmt.Sscanf(line, "at %d deliver accept response message to %d from time %d\n", &ts, &me, &past_ts)
	if err != nil || n != 3 {
		return false
	}

	node := &s.Nodes[me-1]
	halfOfNodes := len(s.Nodes) / 2

	// Declare variables outside the loop to avoid scope issues
	var senderNode, acceptValue, proposalNumber, currentNodeThrowaway int

	// Check messages to find accept request
	for key, msg := range s.Messages {
		if key.Time == past_ts && key.Target == me && key.Type == MsgAcceptRequest {
			// Ensure msg.Content contains the expected string format
			fmt.Sscanf(msg, "Accept response from sender %d value %d sequence %d sent to %d", &senderNode, &acceptValue, &proposalNumber, &currentNodeThrowaway)

			if node.ReceivedAcceptResponse == nil {
				node.ReceivedAcceptResponse = make(map[int]bool)
			}

			// 	fmt.Println(msg)
			// 	fmt.Println(senderNode)
			// 	fmt.Println(acceptValue)
			// 	fmt.Println(proposalNumber)

			switch {
			case node.ReceivedAcceptResponse[senderNode]:
				fmt.Printf("--> accept response from %d sequence %d ignored as a duplicate by %d\n", senderNode, proposalNumber, me)

			default:

				if node.TotalAcceptOkay > halfOfNodes {
					s.Nodes[me-1].AcceptConsensusAchieved = true

					fmt.Printf("--> accept round successful: %d detected consensus with value %d\n", me, node.AcceptValue)
					message := fmt.Sprintf("Accept round successful, %d detected consensus with value %d\n", me, node.AcceptValue)
					s.Messages[key] = message
					s.Nodes[me-1].AcceptConsensusAchieved = true

					for i := range s.Nodes {

						acceptKey := Key{
							Type:   MsgDecideRequest,
							Time:   ts - 1,
							Target: i + 1,
						}
						acceptMessage := fmt.Sprintf("Decide request from sender %d value %d sequence %d sent to %d", me, node.AcceptValue, proposalNumber, i+1)
						s.Messages[acceptKey] = acceptMessage
					}
					fmt.Printf("--> sent decide requests to all nodes from %d with value %d\n", me, node.AcceptValue)

				}

				node.ReceivedAcceptResponse[senderNode] = true
				node.TotalAcceptOkay++
				fmt.Printf("--> positive accept response from %d sequence %d recorded by %d\n", senderNode, proposalNumber, me)

				if node.AcceptConsensusAchieved {
					fmt.Printf("--> valid accept vote ignored by %d because round is already resolved\n", me)
				}
			}

		}
	}

	return true
}

//////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

func (s *State) TryDeliverDecideRequest(line string) bool {
	// Parse the input line
	var ts, me, past_ts int
	n, err := fmt.Sscanf(line, "at %d deliver decide request message to %d from time %d\n", &ts, &me, &past_ts)
	if err != nil || n != 3 {
		return false
	}

	node := &s.Nodes[me-1]
	// fmt.Println(me)
	// Check if the node has already accepted consensus
	// if node.AcceptConsensusAchieved {
	// 	fmt.Printf("--> valid accept vote ignored by %d because round is already resolved\n", me)
	// }

	// Iterate over messages
	for key, msg := range s.Messages {
		if key.Time == past_ts && key.Target == me && key.Type == MsgDecideRequest {
			// Extract the details from the decide request message
			fmt.Sscanf(msg, "Accept round successful, %d detected consensus with value %d\n", me, node.AcceptValue)

			// Record the consensus decision
			decideValue := node.AcceptValue
			node.AcceptConsensusAchieved = true
			fmt.Printf("--> recording consensus value %d at %d\n", decideValue, me)
		}
	}

	return true
}
