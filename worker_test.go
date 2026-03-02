package sdk_test

import (
	"context"
	"testing"

	sdk "mini-workflow-sdk-go"
	"mini-workflow-sdk-go/workflow"

	"github.com/stretchr/testify/assert"
)

func TestWorkerRegistration(t *testing.T) {
	w := sdk.NewWorker(nil, "my-queue")

	// Standard workflow signature
	w.RegisterWorkflow(func(ctx workflow.Context, input string) (string, error) {
		return "ok", nil
	})

	// Standard activity signature
	w.RegisterActivity(func(ctx context.Context, input string) (string, error) {
		return "ok", nil
	})

	// Since we don't expose the maps directly, we just verify it doesn't panic.
	// We've unit-tested the replay engine heavily, so this is just a structural check.
	assert.NotNil(t, w)
}
