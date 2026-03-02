package internal_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	pb "mini-workflow-sdk-go/api"
	"mini-workflow-sdk-go/internal"
	"mini-workflow-sdk-go/workflow"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Dummy activity for reference
func MyActivity(ctx context.Context, input string) (string, error) {
	return input + "-processed", nil
}

// Workflow that calls one activity
func MyWorkflow(ctx workflow.Context, name string) (string, error) {
	var result string
	future := ctx.ExecuteActivity(workflow.ActivityOptions{
		TaskQueue: "test-queue",
	}, MyActivity, name)

	// Will block inside Replay if event not in history
	err := future.Get(ctx, &result)
	if err != nil {
		return "", err
	}
	return "Hello " + result, nil
}

// Workflow that sleeps
func SleepWorkflow(ctx workflow.Context) (string, error) {
	err := workflow.Sleep(ctx, 5*time.Second)
	if err != nil {
		return "", err
	}
	return "woke up", nil
}

// Workflow that panics (simulate a bug)
func PanicWorkflow(ctx workflow.Context) (string, error) {
	panic("user panic in workflow")
}

func parsePayload(t *testing.T, payload []byte, dest interface{}) {
	require.NoError(t, json.Unmarshal(payload, dest))
}

func TestReplay_ActivityNotDone(t *testing.T) {
	input, _ := json.Marshal("world")
	inputAttrs, _ := json.Marshal(map[string]interface{}{
		"input": input,
	})
	history := []*pb.HistoryEvent{
		{EventType: "WorkflowExecutionStarted", Payload: inputAttrs},
	}

	cmds, err := internal.Replay(MyWorkflow, history, "r1")
	require.NoError(t, err)
	require.Len(t, cmds, 1)

	cmd := cmds[0]
	assert.Equal(t, "ScheduleActivityTask", cmd.CommandType)

	var attrs map[string]interface{}
	parsePayload(t, cmd.Attributes, &attrs)
	assert.Equal(t, "mini-workflow-sdk-go/internal_test.MyActivity", attrs["activity_type"]) // Reflect runtime name
}

func TestReplay_ActivityDone(t *testing.T) {
	inputJSON, _ := json.Marshal("world")
	inputAttrs, _ := json.Marshal(map[string]interface{}{
		"input": inputJSON,
	})
	actResultJSON, _ := json.Marshal("world-processed")

	history := []*pb.HistoryEvent{
		{EventType: "WorkflowExecutionStarted", Payload: inputAttrs},
		{EventType: "ActivityTaskScheduled"},
		{EventType: "ActivityTaskStarted"},
		{EventType: "ActivityTaskCompleted", Payload: actResultJSON},
	}

	cmds, err := internal.Replay(MyWorkflow, history, "r1")
	require.NoError(t, err)
	require.Len(t, cmds, 1)

	cmd := cmds[0]
	assert.Equal(t, "CompleteWorkflowExecution", cmd.CommandType)

	var attrs struct {
		Result []byte `json:"result"`
	}
	parsePayload(t, cmd.Attributes, &attrs)

	expectedRes, _ := json.Marshal("Hello world-processed")
	assert.JSONEq(t, string(expectedRes), string(attrs.Result))
}

func TestReplay_SleepNotFired(t *testing.T) {
	history := []*pb.HistoryEvent{
		{EventType: "WorkflowExecutionStarted"},
	}

	cmds, err := internal.Replay(SleepWorkflow, history, "r1")
	require.NoError(t, err)
	require.Len(t, cmds, 1)

	assert.Equal(t, "StartTimer", cmds[0].CommandType)

	var attrs map[string]interface{}
	parsePayload(t, cmds[0].Attributes, &attrs)
	assert.EqualValues(t, 5, attrs["fire_after_seconds"])
}

func TestReplay_SleepFired(t *testing.T) {
	history := []*pb.HistoryEvent{
		{EventType: "WorkflowExecutionStarted"},
		{EventType: "TimerStarted"},
		{EventType: "TimerFired"},
	}

	cmds, err := internal.Replay(SleepWorkflow, history, "r1")
	require.NoError(t, err)
	require.Len(t, cmds, 1)

	assert.Equal(t, "CompleteWorkflowExecution", cmds[0].CommandType)
}

func TestReplay_PanicBubblesUp(t *testing.T) {
	history := []*pb.HistoryEvent{
		{EventType: "WorkflowExecutionStarted"},
	}
	cmds, err := internal.Replay(PanicWorkflow, history, "r1")
	assert.ErrorContains(t, err, "user panic in workflow")
	assert.Empty(t, cmds)
}
