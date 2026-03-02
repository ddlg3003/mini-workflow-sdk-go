package workflow

import (
	"log/slog"
	"time"
)

// ActivityOptions configures how an activity is scheduled.
type ActivityOptions struct {
	TaskQueue               string
	HeartbeatTimeoutSeconds int32
}

// Context is the deterministic workflow execution context. It intercepts
// all operations to ensure they replay correctly based on History.
type Context interface {
	// ExecuteActivity schedules an activity. 'activity' can be a func or string name.
	ExecuteActivity(opts ActivityOptions, activity interface{}, args ...interface{}) Future

	// Now returns the deterministic workflow time based on the last WorkflowTaskStarted event.
	Now() time.Time

	// Sleep suspends the workflow for a deterministic duration using a StartTimer command.
	Sleep(d time.Duration) Future

	// GetLogger returns a logger that is silenced during replay.
	GetLogger() *slog.Logger

	// RunID returns the current workflow run id, useful for deterministic random seeding.
	RunID() string
}
