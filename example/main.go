package main

import (
	"context"
	"fmt"
	"log"
	"time"

	sdk "mini-workflow-sdk-go"
	"mini-workflow-sdk-go/workflow"

	"github.com/google/uuid"
)

// --- Example Activity ---

// FormatGreetingActivity takes a name and returns a formatted greeting string.
func FormatGreetingActivity(ctx context.Context, name string) (string, error) {
	fmt.Printf("[Activity] Formating greeting for %q...\n", name)
	// Simulate some work
	time.Sleep(2 * time.Second)
	return fmt.Sprintf("Hello, %s! Welcome to mini-workflow!", name), nil
}

// --- Example Workflow ---

// GreetingWorkflow is the orchestration function.
func GreetingWorkflow(ctx workflow.Context, name string) (string, error) {
	fmt.Printf("[Workflow] Started execution for %q\n", name)

	// Execute the activity
	fmt.Printf("[Workflow] Scheduling FormatGreetingActivity...\n")
	future := ctx.ExecuteActivity(workflow.ActivityOptions{
		TaskQueue:               "example-queue",
		HeartbeatTimeoutSeconds: 30,
	}, FormatGreetingActivity, name)

	// Block until the activity result is available in history
	fmt.Printf("[Workflow] Yielding and waiting for activity result...\n")
	var result string
	err := future.Get(ctx, &result)
	if err != nil {
		return "", fmt.Errorf("activity failed: %w", err)
	}

	fmt.Printf("[Workflow] Re-awoken! Activity result: %q\n", result)

	// Sleep for 3 seconds deterministically
	fmt.Printf("[Workflow] Sleeping for 3 deterministic seconds...\n")
	if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
		return "", fmt.Errorf("sleep failed: %w", err)
	}
	fmt.Printf("[Workflow] Re-awoken from sleep!\n")

	fmt.Printf("[Workflow] Sleeping for 6 deterministic seconds...\n")
	if err := workflow.Sleep(ctx, 6*time.Second); err != nil {
		return "", fmt.Errorf("sleep failed: %w", err)
	}
	fmt.Printf("[Workflow] Re-awoken from sleep!\n")

	return result + " (processed)", nil
}

func main() {
	// 1. Connect to Frontend service running in Docker
	client, err := sdk.NewClient("localhost:8080")
	if err != nil {
		log.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	// 2. Setup Worker
	taskQueue := "example-queue"
	worker := sdk.NewWorker(client, taskQueue)

	// Register functions
	worker.RegisterWorkflow(GreetingWorkflow)
	worker.RegisterActivity(FormatGreetingActivity)

	// Start worker loops in background
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fmt.Println("Starting worker...")

	// go func() {
	worker.Start(ctx)
	time.Sleep(1 * time.Second)

	// sigs := make(chan os.Signal, 1)

	// signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	// <-sigs
	// 3. Execute the Workflow
	workflowID := uuid.NewString()
	fmt.Printf("\n--- Starting Workflow %q ---\n", workflowID)

	run, err := client.ExecuteWorkflow(context.Background(), sdk.WorkflowOptions{
		ID:        workflowID,
		TaskQueue: taskQueue,
	}, GreetingWorkflow, "Cortex")
	if err != nil {
		log.Fatalf("failed to start workflow: %v", err)
	}

	// fmt.Printf("Workflow successfully started! RunID: %s\n", run.RunID)
	fmt.Println("Waiting for workflow completion...")

	// 4. Block on the result
	//The client will poll history until it's Complete/Failed
	var finalResult string
	err = run.Get(context.Background(), &finalResult)
	if err != nil {
		log.Fatalf("workflow failed: %v", err)
	}

	fmt.Printf("\n--- Workflow Completed ---\nFinal Result: %s\n", finalResult)

}
