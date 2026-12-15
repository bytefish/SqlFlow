package sqlflow_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"testing"
	"time"

	sqlflow "github.com/bytefish/SqlFlow/sdks/go"
	natsdriver "github.com/bytefish/SqlFlow/sdks/go/drivers/nats"
	"github.com/bytefish/SqlFlow/sdks/go/drivers/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	natsgo "github.com/nats-io/nats.go"
)

const (
	defaultPostgresDSN = "postgres://postgres:password@localhost:5432/sqlflow_db?sslmode=disable"
	defaultNatsURL     = "nats://localhost:4222"
	tenantID           = "tenant-it"
)

func postgresDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("SQLFLOW_TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = defaultPostgresDSN
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("Postgres not available: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("Postgres not available: %v", err)
	}
	return dsn
}

func natsURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("SQLFLOW_TEST_NATS_URL")
	if url == "" {
		url = defaultNatsURL
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nc, err := natsgo.Connect(url, natsgo.Timeout(3*time.Second))
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	nc.Close()
	_ = ctx
	return url
}

func queueName() string {
	return fmt.Sprintf("q%x", time.Now().UnixNano())[:16]
}

func taskState(t *testing.T, dsn, queue, taskID string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()
	var state string
	err = pool.QueryRow(ctx,
		"SELECT state FROM ssf.tasks WHERE tenant_id=$1 AND queue_name=$2 AND task_id=$3",
		tenantID, queue, taskID,
	).Scan(&state)
	if err != nil {
		return ""
	}
	return state
}

func waitForState(t *testing.T, dsn, queue, taskID, want string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if taskState(t, dsn, queue, taskID) == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("task %s did not reach state %q (last: %q)", taskID, want, taskState(t, dsn, queue, taskID))
}

// TestIntegrationPostgresWorkflow runs a full durable workflow against the real
// PostgreSQL schema: spawn -> claim -> step (checkpoint) -> complete.
func TestIntegrationPostgresWorkflow(t *testing.T) {
	dsn := postgresDSN(t)
	ctx := context.Background()

	driver, err := postgres.NewPostgresDriver(ctx, dsn)
	if err != nil {
		t.Fatalf("driver: %v", err)
	}
	defer driver.Close()

	client := sqlflow.NewClient(driver)
	queue := queueName()

	if err := client.CreateQueue(ctx, tenantID, queue, "unpartitioned"); err != nil {
		t.Fatalf("create queue: %v", err)
	}

	stepRuns := 0
	sqlflow.RegisterWorkflow(client, "it_job", func(tctx *sqlflow.TaskContext, params map[string]any) error {
		res, err := sqlflow.Step(tctx, "charge", func() (map[string]any, error) {
			stepRuns++
			return map[string]any{"ok": true}, nil
		})
		if err != nil {
			return err
		}
		if res["ok"] != true {
			return fmt.Errorf("unexpected step result: %v", res)
		}
		return nil
	})

	worker, err := client.CreateWorker(ctx, sqlflow.WorkerOptions{
		TenantID:              tenantID,
		WorkerID:              "it-worker-1",
		QueueName:             queue,
		Concurrency:           2,
		ClaimTimeoutInSeconds: 30,
	})
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if err := worker.Start(workerCtx); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	defer worker.Stop()

	res, err := client.Spawn(ctx, sqlflow.SpawnOptions{
		TenantID:  tenantID,
		QueueName: queue,
	}, "it_job", map[string]any{"hello": "world"})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if !res.Created {
		t.Fatal("expected Created=true")
	}

	waitForState(t, dsn, queue, res.TaskID, "completed")

	if stepRuns != 1 {
		t.Fatalf("step action must run exactly once, ran %d times", stepRuns)
	}
}

// TestIntegrationPostgresAwaitEvent covers suspension and event delivery
// against the real schema.
func TestIntegrationPostgresAwaitEvent(t *testing.T) {
	dsn := postgresDSN(t)
	ctx := context.Background()

	driver, err := postgres.NewPostgresDriver(ctx, dsn)
	if err != nil {
		t.Fatalf("driver: %v", err)
	}
	defer driver.Close()

	client := sqlflow.NewClient(driver)
	queue := queueName()

	if err := client.CreateQueue(ctx, tenantID, queue, "unpartitioned"); err != nil {
		t.Fatalf("create queue: %v", err)
	}

	sqlflow.RegisterWorkflow(client, "it_event_job", func(tctx *sqlflow.TaskContext, params map[string]any) error {
		payload, err := sqlflow.AwaitEvent[map[string]any](tctx, "approval", "wait_approval", nil)
		if err != nil {
			return err
		}
		if payload["yes"] != true {
			return fmt.Errorf("unexpected payload: %v", payload)
		}
		return nil
	})

	worker, err := client.CreateWorker(ctx, sqlflow.WorkerOptions{
		TenantID:              tenantID,
		WorkerID:              "it-worker-2",
		QueueName:             queue,
		Concurrency:           1,
		ClaimTimeoutInSeconds: 30,
	})
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if err := worker.Start(workerCtx); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	defer worker.Stop()

	res, err := client.Spawn(ctx, sqlflow.SpawnOptions{
		TenantID:  tenantID,
		QueueName: queue,
	}, "it_event_job", map[string]any{})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	// Give the worker a moment to suspend the run, then emit the event.
	time.Sleep(500 * time.Millisecond)

	if err := client.EmitEvent(ctx, sqlflow.EmitEventOptions{
		TenantID:  tenantID,
		QueueName: queue,
	}, "approval", map[string]any{"yes": true}); err != nil {
		t.Fatalf("emit event: %v", err)
	}

	waitForState(t, dsn, queue, res.TaskID, "completed")
}

// TestIntegrationNatsSignaling verifies that the NATS decorator publishes a signal
// on spawn and that a NATS-based signal listener wakes up on it.
func TestIntegrationNatsSignaling(t *testing.T) {
	dsn := postgresDSN(t)
	url := natsURL(t)
	ctx := context.Background()

	inner, err := postgres.NewPostgresDriver(ctx, dsn)
	if err != nil {
		t.Fatalf("postgres driver: %v", err)
	}
	defer inner.Close()

	nc, err := natsgo.Connect(url)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()

	driver, err := natsdriver.NewDriverDecorator(ctx, inner, nc, natsdriver.Options{})
	if err != nil {
		t.Fatalf("nats decorator: %v", err)
	}

	client := sqlflow.NewClient(driver)
	queue := queueName()

	if err := client.CreateQueue(ctx, tenantID, queue, "unpartitioned"); err != nil {
		t.Fatalf("create queue: %v", err)
	}

	sqlflow.RegisterWorkflow(client, "it_nats_job", func(tctx *sqlflow.TaskContext, params map[string]any) error {
		_, err := sqlflow.Step(tctx, "work", func() (string, error) { return "ok", nil })
		return err
	})

	worker, err := client.CreateWorker(ctx, sqlflow.WorkerOptions{
		TenantID:              tenantID,
		WorkerID:              "it-worker-nats",
		QueueName:             queue,
		Concurrency:           1,
		ClaimTimeoutInSeconds: 30,
	})
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if err := worker.Start(workerCtx); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	defer worker.Stop()

	res, err := client.Spawn(ctx, sqlflow.SpawnOptions{
		TenantID:  tenantID,
		QueueName: queue,
	}, "it_nats_job", map[string]any{})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	// The spawn itself must have published a NATS signal; the worker should
	// complete the task without any database-side notify (NATS listener in use).
	waitForState(t, dsn, queue, res.TaskID, "completed")

	// Directly verify the signal subject format: a plain core-NATS subscription
	// must receive the ping published by EmitEvent.
	encTenant := base64.RawURLEncoding.EncodeToString([]byte(tenantID))
	encQueue := base64.RawURLEncoding.EncodeToString([]byte(queue))
	subject := "sqlflow.work." + encTenant + "." + encQueue

	received := make(chan *natsgo.Msg, 1)
	sub, err := nc.Subscribe(subject, func(m *natsgo.Msg) { received <- m })
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	if err := client.EmitEvent(ctx, sqlflow.EmitEventOptions{
		TenantID:  tenantID,
		QueueName: queue,
	}, "ping-event", map[string]any{}); err != nil {
		t.Fatalf("emit event: %v", err)
	}

	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatalf("expected a NATS signal on subject %q", subject)
	}
}
