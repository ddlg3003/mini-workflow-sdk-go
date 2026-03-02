package internal

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"time"

	pb "mini-workflow-sdk-go/api"
	"mini-workflow-sdk-go/workflow"
)

type yieldPanic struct{}

type settableFuture struct {
	resolved bool
	val      []byte
	err      error
}

func (f *settableFuture) Get(ctx workflow.Context, resultPtr interface{}) error {
	if !f.resolved {
		panic(yieldPanic{}) // yield execution back to the worker
	}
	if f.err != nil {
		return f.err
	}
	if resultPtr != nil && len(f.val) > 0 {
		var payload struct {
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(f.val, &payload); err == nil && len(payload.Result) > 0 {
			return json.Unmarshal(payload.Result, resultPtr)
		}
		// Fallback in case the val itself is the raw serialized data
		return json.Unmarshal(f.val, resultPtr)
	}
	return nil
}

type replayContext struct {
	history          []*pb.HistoryEvent
	cursor           int
	runID            string
	commands         []*pb.Command
	activityCounter  int
	timerCounter     int
	lastWorkflowTime time.Time
}

func (c *replayContext) RunID() string {
	return c.runID
}

func (c *replayContext) Now() time.Time {
	return c.lastWorkflowTime
}

func (c *replayContext) GetLogger() *slog.Logger {
	// For a real SDK, we'd return a no-op logger during replay and a real one during active execution.
	// For simplicity, we return a discarded logger.
	return slog.New(slog.DiscardHandler)
}

func getActivityName(activityFn interface{}) string {
	if name, ok := activityFn.(string); ok {
		return name
	}
	// Return the function name
	fnValue := reflect.ValueOf(activityFn)
	if fnValue.Kind() == reflect.Func {
		return runtime.FuncForPC(fnValue.Pointer()).Name()
	}
	return "unknown_activity"
}

func (c *replayContext) ExecuteActivity(opts workflow.ActivityOptions, activityFn interface{}, args ...interface{}) workflow.Future {
	activityType := getActivityName(activityFn)
	c.activityCounter++
	activityID := fmt.Sprintf("activity-%d", c.activityCounter)

	// Serialize input
	var input []byte
	if len(args) > 0 {
		input, _ = json.Marshal(args[0])
	}

	// 1. Scan history forward to find the result of this activity
	for i := c.cursor; i < len(c.history); i++ {
		ev := c.history[i]
		if ev.EventType == "ActivityTaskCompleted" || ev.EventType == "ActivityTaskFailed" {
			// In a full implementation, we'd match the ActivityID from the event payload.
			// Here we assume events are recorded in deterministic order.
			c.cursor = i + 1 // advance cursor past this event
			if ev.EventType == "ActivityTaskCompleted" {
				return &settableFuture{resolved: true, val: ev.Payload, err: nil}
			}
			return &settableFuture{resolved: true, val: nil, err: fmt.Errorf("%s", string(ev.Payload))}
		}
	}

	// 2. Not found in history -> emit ScheduleActivityTask
	attrs, _ := json.Marshal(map[string]interface{}{
		"activity_id":               activityID,
		"activity_type":             activityType,
		"task_queue":                opts.TaskQueue,
		"input":                     input,
		"heartbeat_timeout_seconds": opts.HeartbeatTimeoutSeconds,
	})

	c.commands = append(c.commands, &pb.Command{
		CommandType: "ScheduleActivityTask",
		Attributes:  attrs,
	})

	return &settableFuture{resolved: false}
}

func (c *replayContext) Sleep(d time.Duration) workflow.Future {
	c.timerCounter++
	timerID := fmt.Sprintf("timer-%d", c.timerCounter)

	// Scan history for TimerFired
	for i := c.cursor; i < len(c.history); i++ {
		ev := c.history[i]
		if ev.EventType == "TimerFired" {
			c.cursor = i + 1
			return &settableFuture{resolved: true, val: nil, err: nil}
		}
	}

	// Emitting StartTimer
	attrs, _ := json.Marshal(map[string]interface{}{
		"timer_id":           timerID,
		"fire_after_seconds": int(d.Seconds()),
	})

	c.commands = append(c.commands, &pb.Command{
		CommandType: "StartTimer",
		Attributes:  attrs,
	})

	return &settableFuture{resolved: false}
}
