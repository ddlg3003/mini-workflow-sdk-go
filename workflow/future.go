package workflow

// Future represents the result of an asynchronous operation (e.g., an activity execution or a timer).
// Workflows block on Future.Get() until the result is available in history, or the executor
// pauses the workflow to emit the command.
type Future interface {
	Get(ctx Context, resultPtr interface{}) error
}
