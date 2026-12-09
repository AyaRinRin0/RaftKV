package test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"raftkv/internal/kv"
)

type linInput struct {
	Op    string
	Value string
}

type linOutput struct {
	Value string
	Found bool
}

type registerState struct {
	value  string
	exists bool
}

func registerModel() porcupine.Model {
	return porcupine.Model{
		Init: func() interface{} { return registerState{} },
		Step: func(state, input, output interface{}) (bool, interface{}) {
			current := state.(registerState)
			in := input.(linInput)
			out := output.(linOutput)

			switch in.Op {
			case "put":
				return true, registerState{value: in.Value, exists: true}
			case "get":
				if out.Found != current.exists || out.Value != current.value {
					return false, current
				}
				return true, current
			default:
				return false, current
			}
		},
	}
}

// TestLinearizableKV runs 5 concurrent clients against a single key and checks
// the recorded history with Porcupine.
func TestLinearizableKV(t *testing.T) {
	e := newMemoryEnv(t, 3)
	defer e.c.Shutdown()

	leader := e.waitLeader(3 * time.Second)
	server := e.servers[leader]

	const (
		clients      = 5
		opsPerClient = 1000
	)

	var (
		mu      sync.Mutex
		history = make([]porcupine.Operation, 0, clients*opsPerClient)
		wg      sync.WaitGroup
		errCh   = make(chan error, clients)
	)

	for clientID := 0; clientID < clients; clientID++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			clientKey := fmt.Sprintf("lin-%d", clientID)

			for i := 0; i < opsPerClient; i++ {
				requestID := uint64(i + 1)
				op := "put"
				value := fmt.Sprintf("c%d-%d", clientID, i)
				if i%2 == 1 {
					op = "get"
					value = ""
				}

				input := linInput{Op: op, Value: value}
				call := time.Now().UnixNano()

				var out linOutput
				var err error
				for attempt := 0; attempt < 5; attempt++ {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					if op == "put" {
						var response kv.Response
						response, err = server.Put(ctx, "lin", value, clientKey, requestID)
						if err == nil {
							out = linOutput{Value: response.Value, Found: response.Found}
						}
					} else {
						var response kv.Response
						response, err = server.Get(ctx, "lin", clientKey, requestID)
						if err == nil {
							out = linOutput{Value: response.Value, Found: response.Found}
						}
					}
					cancel()
					if err == nil {
						break
					}
					if retryable(err) {
						time.Sleep(time.Millisecond)
						continue
					}
					break
				}
				if err != nil {
					errCh <- fmt.Errorf("client %d op %d: %w", clientID, i, err)
					return
				}

				ret := time.Now().UnixNano()
				mu.Lock()
				history = append(history, porcupine.Operation{
					ClientId: clientID,
					Input:    input,
					Call:     call,
					Output:   out,
					Return:   ret,
				})
				mu.Unlock()
			}
		}(clientID)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("operation failed: %v", err)
	}

	if len(history) != clients*opsPerClient {
		t.Fatalf("history size = %d, want %d", len(history), clients*opsPerClient)
	}

	result := porcupine.CheckOperationsTimeout(registerModel(), history, 30*time.Second)
	if result != porcupine.Ok {
		t.Fatalf("linearizability check = %s over %d operations", result, len(history))
	}
	t.Logf("linearizability: %d operations linearizable", len(history))
}
