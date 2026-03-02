package internal

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	pb "mini-workflow-sdk-go/api"
)

// Replay executes the workflow function against the provided history.
// It returns the list of Commands that the workflow emitted (e.g. ScheduleActivity, CompleteWorkflow).
// If the workflow panics with yieldPanic, it returns the accumulated commands and nil error.
// If the workflow finishes normally, it appends CompleteWorkflowExecution.
func Replay(wfFn interface{}, history []*pb.HistoryEvent, runID string) (commands []*pb.Command, resultErr error) {
	// Find the Start event to extract initial arguments and time
	var inputPayload []byte
	var workflowTime time.Time
	for _, ev := range history {
		if ev.EventType == "WorkflowExecutionStarted" {
			workflowTime = time.UnixMilli(ev.Timestamp)
			var startAttrs struct {
				Input []byte `json:"input"`
			}
			if err := json.Unmarshal(ev.Payload, &startAttrs); err == nil {
				inputPayload = startAttrs.Input
			}
			if inputPayload == nil {
				inputPayload = []byte(`null`) // in case it's empty
			}
			break
		}
	}

	ctx := &replayContext{
		history:          history,
		cursor:           0,
		runID:            runID,
		lastWorkflowTime: workflowTime,
	}

	// Recover from yield panic or real panic
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(yieldPanic); ok {
				// The workflow successfully yielded waiting for an event.
				// Return the commands accumulated so far.
				commands = ctx.commands
				resultErr = nil
				return
			}
			// It was a real panic in the user's workflow code.
			commands = nil
			resultErr = fmt.Errorf("workflow panic: %v", r)
		}
	}()

	// Use reflection to call the workflow function
	fnValue := reflect.ValueOf(wfFn)
	fnType := fnValue.Type()

	// Prepare arguments: the first argument is always workflow.Context
	args := []reflect.Value{reflect.ValueOf(ctx)}

	// If there's a second argument, unmarshal the input payload into it
	if len(inputPayload) > 0 && string(inputPayload) != "null" {
		if fnType.NumIn() > 1 {
			argType := fnType.In(1)
			argPtr := reflect.New(argType)

			// The SDK client marshals arguments as a JSON array (e.g., `["Cortex"]`).
			var inputs []json.RawMessage
			if err := json.Unmarshal(inputPayload, &inputs); err == nil && len(inputs) > 0 {
				if err := json.Unmarshal(inputs[0], argPtr.Interface()); err == nil {
					args = append(args, argPtr.Elem())
				} else {
					args = append(args, reflect.Zero(argType))
				}
			} else {
				// Fallback to directly unmarshaling if it's not an array
				if err := json.Unmarshal(inputPayload, argPtr.Interface()); err == nil {
					args = append(args, argPtr.Elem())
				} else {
					args = append(args, reflect.Zero(argType))
				}
			}
		}
	}

	// Call the function
	results := fnValue.Call(args)

	// Function finished!
	// Typically returns (result interface{}, err error)
	var runResult []byte
	if len(results) > 0 {
		res := results[0].Interface()
		if res != nil {
			runResult, _ = json.Marshal(res)
		}
	}
	if len(results) > 1 && !results[1].IsNil() {
		errVal := results[1].Interface().(error)
		return nil, errVal
	}

	// Emit CompleteWorkflowExecution command
	attrs, _ := json.Marshal(map[string]interface{}{
		"result": runResult,
	})
	ctx.commands = append(ctx.commands, &pb.Command{
		CommandType: "CompleteWorkflowExecution",
		Attributes:  attrs,
	})

	return ctx.commands, nil
}
