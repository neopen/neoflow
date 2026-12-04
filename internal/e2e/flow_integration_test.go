// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	executionapp "github.com/neopen/neoflow/internal/application/execution"
	outboxapp "github.com/neopen/neoflow/internal/application/outbox"
	"github.com/neopen/neoflow/internal/application/ports"
	schedulerapp "github.com/neopen/neoflow/internal/application/scheduler"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/contracts"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/infrastructure/postgres"
	"github.com/neopen/neoflow/internal/infrastructure/redisstream"
	"github.com/neopen/neoflow/internal/messaging"
	executionmsg "github.com/neopen/neoflow/internal/messaging/execution"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
)

const fanOutDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: fan-out
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
      agent: %[1]s
    - id: b
      taskType: noop
      agent: %[1]s
    - id: c
      taskType: noop
      agent: %[1]s
    - id: d
      taskType: noop
      agent: %[1]s
    - id: e
      taskType: noop
      agent: %[1]s
  edges:
    - from: START
      to: a
    - from: START
      to: b
    - from: START
      to: c
    - from: a
      to: d
    - from: b
      to: d
    - from: c
      to: e
    - from: d
      to: END
    - from: e
      to: END
`

func nodeStates(nodes []*execution.NodeExecution) string {
	result := ""
	for _, node := range nodes {
		if result != "" {
			result += ","
		}
		result += node.NodeID + "=" + string(node.State)
	}
	return result
}

type dispatchPayload struct {
	Assignment struct {
		AssignmentID string `json:"assignment_id"`
		ExecutionID  string `json:"execution_id"`
		TaskID       string `json:"task_id"`
		Target       struct {
			WorkerInstanceID string `json:"worker_instance_id"`
		} `json:"target"`
		Lease struct {
			FencingToken int64 `json:"fencing_token"`
		} `json:"lease"`
	} `json:"assignment"`
	Task struct {
		TaskID string `json:"task_id"`
	} `json:"task"`
}

func TestFanOutExecutionClosesWithTwoWorkers(t *testing.T) {
	dsn := os.Getenv("NEOFLOW_TEST_DSN")
	redisURL := os.Getenv("NEOFLOW_TEST_REDIS_URL")
	if dsn == "" || redisURL == "" {
		t.Skip("NEOFLOW_TEST_DSN and NEOFLOW_TEST_REDIS_URL are required")
	}
	contractsDir := os.Getenv("NEOFLOW_CONTRACTS_DIR")
	if contractsDir == "" {
		contractsDir = filepath.Join("..", "..", "..", "helpenx-community-contracts", "schemas")
	}
	contractRegistry, err := contracts.LoadRegistryWithProfile(contractsDir, "neoflow")
	if err != nil {
		t.Skipf("community contracts not available: %v", err)
	}
	if err := postgres.Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := postgres.NewPool(ctx, dsn, 8, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	transactor := postgres.NewTransactor(pool)

	prefix := "neoflow-e2e-" + uuid.NewString()[:8]
	client, err := redisstream.NewClient(redisURL, redisstream.ClientOptions{})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	transport, err := redisstream.New(client, redisstream.Options{
		Prefix: prefix, Environment: "test", ConsumerGroup: "neoflow-e2e",
		ConsumerName: "neoflow-e2e", MaxLen: 10000, ClaimMinIdle: time.Second,
		ReadBlock: 100 * time.Millisecond, Reconnect: time.Second, Batch: 10, MaxDeliveries: 5,
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("redisstream.New() error = %v", err)
	}

	wfService, err := workflowapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("workflow NewService() error = %v", err)
	}
	execService, err := executionapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("execution NewService() error = %v", err)
	}
	execHandler, err := executionmsg.NewHandler(execService, contractRegistry, logger)
	if err != nil {
		t.Fatalf("execution NewHandler() error = %v", err)
	}
	scheduler, err := schedulerapp.NewService(transactor, idgen.UUIDv7{}, clock.System{}, contractRegistry.ContractVersion(), schedulerapp.DefaultOptions())
	if err != nil {
		t.Fatalf("scheduler NewService() error = %v", err)
	}
	publisher, err := outboxapp.NewPublisher(transactor, transport, clock.System{}, 50)
	if err != nil {
		t.Fatalf("NewPublisher() error = %v", err)
	}

	now := time.Now().UTC()
	agentID := "agent-" + uuid.NewString()
	workerIDs := []string{"worker-" + uuid.NewString(), "worker-" + uuid.NewString()}
	instances := make([]*registry.WorkerInstance, 0, len(workerIDs))
	for i, workerID := range workerIDs {
		instance, err := registry.Register(registry.RegisterParams{
			WorkerInstanceID:  fmt.Sprintf("worker-instance-%d-%s", i, uuid.NewString()[:8]),
			NeoTaskInstanceID: fmt.Sprintf("neotask-%d-%s", i, uuid.NewString()[:8]),
			WorkerID:          workerID, RuntimeVersion: "1.4.0",
			RegistrationID: "registration-" + uuid.NewString(), RegistrationHash: "hash",
			Advertisements: json.RawMessage(fmt.Sprintf(`[{
				"advertisement_id": "ad-%d",
				"worker_id": %q,
				"worker_instance_id": "worker-instance",
				"agent_id": %q,
				"agent_version": "1.0.0",
				"advertisement_version": 1,
				"capabilities": [{"capability_type": "noop", "capability_version": "1.0.0"}],
				"reported_at": "2026-12-03T00:00:00Z"
			}]`, i, workerID, agentID)),
			RegisteredAt: now, ExpiresAt: now.Add(time.Hour), Now: now,
		})
		if err != nil {
			t.Fatalf("registry.Register() error = %v", err)
		}
		if _, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 1, registry.StatusReady, registry.HeartbeatLoad{}, now, now); err != nil {
			t.Fatalf("ApplyHeartbeat() error = %v", err)
		}
		if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
			return store.Workers().Create(ctx, instance)
		}); err != nil {
			t.Fatalf("create worker error = %v", err)
		}
		instances = append(instances, instance)
	}

	tenantID := uuid.NewString()
	created, err := wfService.Create(ctx, workflowapp.CreateInput{TenantID: tenantID, Document: []byte(fmt.Sprintf(fanOutDocument, agentID))})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	run, err := wfService.StartRun(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1 OR subject_id IN
			(SELECT id::text FROM assignments WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_runs WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM node_dependencies WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_nodes WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_versions WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		for _, instance := range instances {
			_, _ = pool.Exec(bg, `DELETE FROM worker_instances WHERE worker_instance_id = $1`, instance.WorkerInstanceID)
		}
		keys, _ := client.Keys(bg, prefix+"*").Result()
		if len(keys) > 0 {
			_ = client.Del(bg, keys...).Err()
		}
		_ = transport.Close(bg)
		_ = client.Close()
		pool.Close()
	})

	go func() {
		if err := transport.Subscribe(ctx, ports.Subscription{Topic: protocol.TopicExecutionAssignmentIn, ConsumerGroup: "neoflow-e2e-flow"},
			messaging.WithInbox(transactor, execHandler.HandleAcknowledgement)); err != nil {
			t.Logf("ack subscription stopped: %v", err)
		}
	}()
	go func() {
		if err := transport.Subscribe(ctx, ports.Subscription{Topic: protocol.TopicExecutionResultIn, ConsumerGroup: "neoflow-e2e-flow"},
			messaging.WithInbox(transactor, execHandler.HandleResult)); err != nil {
			t.Logf("result subscription stopped: %v", err)
		}
	}()

	for _, instance := range instances {
		workerID := instance.WorkerInstanceID
		go func() {
			topic := protocol.TopicExecutionAssignPrefix + workerID
			_ = transport.Subscribe(ctx, ports.Subscription{Topic: topic, ConsumerGroup: "neoflow-e2e-worker"},
				func(ctx context.Context, envelope ports.Envelope) error {
					var document dispatchPayload
					if err := json.Unmarshal(envelope.Payload, &document); err != nil {
						return err
					}
					ack, _ := json.Marshal(map[string]any{
						"assignment_id":      document.Assignment.AssignmentID,
						"acknowledged_at":    time.Now().UTC(),
						"status":             "ACCEPTED",
						"worker_instance_id": document.Assignment.Target.WorkerInstanceID,
						"fencing_token":      document.Assignment.Lease.FencingToken,
					})
					if err := transport.Publish(ctx, protocol.TopicExecutionAssignmentIn, ports.Envelope{
						MessageID: "ack-" + uuid.NewString(), Type: protocol.TypeAssignmentAccepted,
						Subject: document.Assignment.AssignmentID, Payload: ack,
					}); err != nil {
						return err
					}
					go func() {
						time.Sleep(300 * time.Millisecond)
						result, _ := json.Marshal(map[string]any{
							"execution_id":  document.Assignment.ExecutionID,
							"task_id":       document.Task.TaskID,
							"result_status": "SUCCEEDED",
							"result_data":   map[string]any{},
							"reported_at":   time.Now().UTC(),
						})
						_ = transport.Publish(context.Background(), protocol.TopicExecutionResultIn, ports.Envelope{
							MessageID: "result-" + uuid.NewString(), Type: protocol.TypeExecutionSucceeded,
							Subject: document.Assignment.ExecutionID, Payload: result,
						})
					}()
					return nil
				})
		}()
	}

	deadline := time.Now().Add(20 * time.Second)
	var final workflowapp.RunView
	lastReport := time.Now()
	for time.Now().Before(deadline) {
		assigned, err := scheduler.DispatchOnce(ctx)
		if err != nil {
			t.Fatalf("DispatchOnce() error = %v", err)
		}
		published, err := publisher.PublishOnce(ctx)
		if err != nil {
			t.Fatalf("PublishOnce() error = %v", err)
		}
		view, err := wfService.GetRun(ctx, tenantID, created.ID, run.Run.ID)
		if err != nil {
			t.Fatalf("GetRun() error = %v", err)
		}
		final = view
		if assigned > 0 || published > 0 {
			t.Logf("assigned=%d published=%d run=%s nodes=%s", assigned, published, view.Run.State, nodeStates(view.Nodes))
		}
		if time.Since(lastReport) > 3*time.Second {
			lastReport = time.Now()
			var assignments int
			var inbox int
			var statuses string
			_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM assignments WHERE workflow_id = $1`, created.ID).Scan(&assignments)
			_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM inbox_messages`).Scan(&inbox)
			_ = pool.QueryRow(ctx, `SELECT string_agg(id::text || ':' || status || ':' || fencing_token::text, ',')
				FROM assignments WHERE workflow_id = $1`, created.ID).Scan(&statuses)
			t.Logf("progress run=%s nodes=%s assignments=%d[%s] inbox=%d", view.Run.State, nodeStates(view.Nodes), assignments, statuses, inbox)
		}
		if view.Run.State.Terminal() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if final.Run.State != execution.RunSucceeded {
		t.Fatalf("run did not succeed: %+v", final.Run)
	}
	for _, node := range final.Nodes {
		if node.State != execution.NodeSucceeded {
			t.Errorf("node %s state = %s", node.NodeID, node.State)
		}
	}
	var workers int
	if err := pool.QueryRow(ctx,
		`SELECT COUNT(DISTINCT worker_instance_id) FROM assignments WHERE workflow_id = $1`, created.ID).
		Scan(&workers); err != nil {
		t.Fatalf("count workers: %v", err)
	}
	if workers != 2 {
		t.Fatalf("workers = %d, want 2", workers)
	}
}
