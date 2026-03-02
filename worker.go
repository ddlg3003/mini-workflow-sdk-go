package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"sync"

	pb "mini-workflow-sdk-go/api"
	"mini-workflow-sdk-go/internal"
)

// Worker polls tasks from the server and executes workflows and activities.
type Worker struct {
	client     *Client
	taskQueue  string
	workflows  map[string]interface{}
	activities map[string]interface{}
	wg         sync.WaitGroup
	logger     *slog.Logger
}

// NewWorker constructs a new worker.
func NewWorker(client *Client, taskQueue string) *Worker {
	return &Worker{
		client:     client,
		taskQueue:  taskQueue,
		workflows:  make(map[string]interface{}),
		activities: make(map[string]interface{}),
		logger:     slog.Default().With("task_queue", taskQueue),
	}
}

func getFunctionName(fn interface{}) string {
	if name, ok := fn.(string); ok {
		return name
	}
	fnValue := reflect.ValueOf(fn)
	return runtime.FuncForPC(fnValue.Pointer()).Name()
}

// RegisterWorkflow registers a workflow function with the worker.
func (w *Worker) RegisterWorkflow(fn interface{}) {
	w.workflows[getFunctionName(fn)] = fn
}

// RegisterActivity registers an activity function with the worker.
func (w *Worker) RegisterActivity(fn interface{}) {
	w.activities[getFunctionName(fn)] = fn
}

// Start begins polling for tasks in the background. Does not block.
func (w *Worker) Start(ctx context.Context) {
	w.wg.Add(2)
	go w.workflowPollLoop(ctx)
	go w.activityPollLoop(ctx)
}

// Run blocks until the context is canceled and all polling loops have drained.
func (w *Worker) Run(ctx context.Context) error {
	w.Start(ctx)
	w.wg.Wait()
	return nil
}

func (w *Worker) workflowPollLoop(ctx context.Context) {
	defer w.wg.Done()
	w.logger.Info("Starting workflow poll loop")

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		resp, err := w.client.stub.PollWorkflowTaskQueue(ctx, &pb.PollWorkflowTaskQueueRequest{
			TaskQueue: w.taskQueue,
		})
		if err != nil {
			continue
		}

		if resp == nil || len(resp.TaskToken) == 0 {
			continue // standard long-poll timeout returned nothing
		}

		w.handleWorkflowTask(ctx, resp)
	}
}

func (w *Worker) activityPollLoop(ctx context.Context) {
	defer w.wg.Done()
	w.logger.Info("Starting activity poll loop")

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		resp, err := w.client.stub.PollActivityTaskQueue(ctx, &pb.PollActivityTaskQueueRequest{
			TaskQueue: w.taskQueue,
		})
		if err != nil {
			continue
		}

		if resp == nil || len(resp.TaskToken) == 0 {
			continue
		}

		w.handleActivityTask(ctx, resp)
	}
}

func (w *Worker) handleWorkflowTask(ctx context.Context, task *pb.PollWorkflowTaskQueueResponse) {
	// 1. We need the RunID and the workflow type to know what to run.
	// We extract these from the history (first event).
	if len(task.History) == 0 {
		return
	}
	firstEv := task.History[0]
	if firstEv.EventType != "WorkflowExecutionStarted" {
		w.logger.Error("First event is not WorkflowExecutionStarted")
		return
	}

	var startAttrs struct {
		RunID string `json:"run_id"`
	}
	_ = json.Unmarshal(firstEv.Payload, &startAttrs)

	wfFn, ok := w.workflows[task.WorkflowType]
	if !ok {
		// Attempt to fail the task
		_, _ = w.client.stub.RespondWorkflowTaskFailed(ctx, &pb.RespondWorkflowTaskFailedRequest{
			TaskToken: task.TaskToken,
			Cause:     fmt.Sprintf("workflow type %q not registered", task.WorkflowType),
		})
		return
	}

	// 2. Feed history into Replay Engine
	commands, err := internal.Replay(wfFn, task.History, startAttrs.RunID)

	// 3. Respond
	if err != nil {
		_, _ = w.client.stub.RespondWorkflowTaskFailed(ctx, &pb.RespondWorkflowTaskFailedRequest{
			TaskToken: task.TaskToken,
			Cause:     err.Error(),
		})
	} else {
		_, _ = w.client.stub.RespondWorkflowTaskCompleted(ctx, &pb.RespondWorkflowTaskCompletedRequest{
			TaskToken: task.TaskToken,
			Commands:  commands,
		})
	}
}

func (w *Worker) handleActivityTask(ctx context.Context, task *pb.PollActivityTaskQueueResponse) {
	actFn, ok := w.activities[task.ActivityType]
	if !ok {
		_, _ = w.client.stub.RespondActivityTaskFailed(ctx, &pb.RespondActivityTaskFailedRequest{
			TaskToken: task.TaskToken,
			Reason:    fmt.Sprintf("activity type %q not registered", task.ActivityType),
		})
		return
	}

	fnValue := reflect.ValueOf(actFn)
	fnType := fnValue.Type()

	var args []reflect.Value

	// Activity might take (ctx context.Context, inputType) or just (inputType).
	// We check if first arg is context.Context
	var ctxType = reflect.TypeOf((*context.Context)(nil)).Elem()
	takesCtx := fnType.NumIn() > 0 && fnType.In(0).Implements(ctxType)

	if takesCtx {
		args = append(args, reflect.ValueOf(ctx))
	}

	argIndex := len(args)
	if fnType.NumIn() > argIndex {
		argType := fnType.In(argIndex)
		argPtr := reflect.New(argType)
		if len(task.Input) > 0 {
			if err := json.Unmarshal(task.Input, argPtr.Interface()); err != nil {
				_, _ = w.client.stub.RespondActivityTaskFailed(ctx, &pb.RespondActivityTaskFailedRequest{
					TaskToken: task.TaskToken,
					Reason:    fmt.Sprintf("failed to unmarshal activity input: %v", err),
				})
				return
			}
		}
		args = append(args, argPtr.Elem())
	}

	// Catch panics in activity execution
	defer func() {
		if r := recover(); r != nil {
			_, _ = w.client.stub.RespondActivityTaskFailed(ctx, &pb.RespondActivityTaskFailedRequest{
				TaskToken: task.TaskToken,
				Reason:    fmt.Sprintf("activity panic: %v", r),
			})
		}
	}()

	results := fnValue.Call(args)

	// Process output
	var resultPayload []byte
	var executionErr error

	if len(results) > 0 {
		// Output is either (res, err) or just (err) or just (res)
		// Usually (res, err).
		lastRes := results[len(results)-1].Interface()
		if err, isErr := lastRes.(error); isErr {
			executionErr = err
		}

		if len(results) > 1 || executionErr == nil {
			firstRes := results[0].Interface()
			if firstRes != nil {
				resultPayload, _ = json.Marshal(firstRes)
			}
		}
	}

	if executionErr != nil {
		_, _ = w.client.stub.RespondActivityTaskFailed(ctx, &pb.RespondActivityTaskFailedRequest{
			TaskToken: task.TaskToken,
			Reason:    executionErr.Error(),
		})
	} else {
		_, _ = w.client.stub.RespondActivityTaskCompleted(ctx, &pb.RespondActivityTaskCompletedRequest{
			TaskToken: task.TaskToken,
			Result:    resultPayload,
		})
	}
}
