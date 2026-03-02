package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"time"

	pb "mini-workflow-sdk-go/api"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// WorkflowOptions configures how a workflow executes.
type WorkflowOptions struct {
	ID        string
	TaskQueue string
}

// WorkflowRun is a handle to a running workflow execution.
type WorkflowRun struct {
	WorkflowID string
	RunID      string
	client     *Client
}

// Get blocks until the workflow completes and unmarshals its result into resultPtr.
func (r *WorkflowRun) Get(ctx context.Context, resultPtr interface{}) error {
	// A real SDK uses long polling here.
	// For simplicity, we just poll the history API normally until it's Complete.
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		resp, err := r.client.stub.GetWorkflowExecutionHistory(ctx, &pb.GetHistoryRequest{
			WorkflowId: r.WorkflowID,
			RunId:      r.RunID,
		})
		if err != nil {
			return err
		}

		// Look for completion/failure at the end of history
		if len(resp.History) > 0 {
			lastEv := resp.History[len(resp.History)-1]
			switch lastEv.EventType {
			case "WorkflowExecutionCompleted":
				if resultPtr != nil && len(lastEv.Payload) > 0 {
					var res struct {
						Result []byte `json:"result"`
					}
					err := json.Unmarshal(lastEv.Payload, &res)
					if err != nil {
						return err
					}
					if res.Result != nil {
						return json.Unmarshal(res.Result, resultPtr)
					}
				}
				return nil
			case "WorkflowExecutionFailed":
				return fmt.Errorf("workflow failed: %s", string(lastEv.Payload))
			}
		}

		time.Sleep(5 * time.Second)
	}
}

// Client is a wrapper for communicating with the Frontend Service over gRPC.
type Client struct {
	conn *grpc.ClientConn
	stub pb.FrontendServiceClient
}

// NewClient dials the frontend service Address.
func NewClient(addr string) (*Client, error) {
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &Client{
		conn: conn,
		stub: pb.NewFrontendServiceClient(conn),
	}, nil
}

// Close closes the underlying gRPC connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

func getWorkflowName(fn interface{}) string {
	if name, ok := fn.(string); ok {
		return name
	}
	fnValue := reflect.ValueOf(fn)
	return runtime.FuncForPC(fnValue.Pointer()).Name()
}

// ExecuteWorkflow starts a single workflow execution.
func (c *Client) ExecuteWorkflow(ctx context.Context, opts WorkflowOptions, workflowFn interface{}, args ...interface{}) (*WorkflowRun, error) {
	if opts.ID == "" {
		opts.ID = uuid.NewString()
	}

	workflowType := getWorkflowName(workflowFn)

	// In Go SDK, we serialize args as a JSON array.
	// We use reflection so single primitive values marshal nicely.
	var input []byte
	if len(args) > 0 {
		var err error
		if len(args) == 1 {
			val := reflect.ValueOf(args[0])
			if val.Kind() == reflect.Ptr {
				val = val.Elem()
			}

			// Marshal as [value]
			slice := []interface{}{val.Interface()}
			input, err = json.Marshal(slice)
		} else {
			input, err = json.Marshal(args)
		}

		if err != nil {
			return nil, fmt.Errorf("failed to serialize input: %w", err)
		}
	}

	resp, err := c.stub.StartWorkflow(ctx, &pb.StartWorkflowRequest{
		WorkflowId:   opts.ID,
		WorkflowType: workflowType,
		TaskQueue:    opts.TaskQueue,
		Input:        input,
	})
	if err != nil {
		return nil, err
	}

	return &WorkflowRun{
		WorkflowID: opts.ID,
		RunID:      resp.RunId,
		client:     c,
	}, nil
}

// SignalWorkflow sends a signal command to the running execution.
func (c *Client) SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, data interface{}) error {
	payload, _ := json.Marshal(data)
	_, err := c.stub.SignalWorkflow(ctx, &pb.SignalWorkflowRequest{
		WorkflowId: workflowID,
		RunId:      runID,
		SignalName: signalName,
		Input:      payload,
	})
	return err
}

// QueryWorkflow queries a given workflow.
func (c *Client) QueryWorkflow(ctx context.Context, workflowID, runID, queryType string, args interface{}) ([]byte, error) {
	payload, _ := json.Marshal(args)
	resp, err := c.stub.QueryWorkflow(ctx, &pb.QueryWorkflowRequest{
		WorkflowId: workflowID,
		RunId:      runID,
		QueryType:  queryType,
		QueryArgs:  payload,
	})
	if err != nil {
		return nil, err
	}
	return resp.QueryResult, nil
}
