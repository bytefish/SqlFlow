package sqlflow

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeDriver is an in-memory Driver implementation for unit tests.
type fakeDriver struct {
	mu sync.Mutex

	claimQty       int
	claimCalls     int
	releaseCalls   int
	claimed        []ClaimedTask
	checkpoint     *CheckpointState
	setCheckpoint  string
	awaitResult    *AwaitEventResult
	completeCalled bool
	failCalled     bool
}

func (f *fakeDriver) CreateQueue(ctx context.Context, tenantID string, queueName string, storageMode string) error {
	return nil
}

func (f *fakeDriver) SpawnTask(ctx context.Context, tenantID string, queueName string, taskName string, params []byte, options []byte) (*SpawnResult, error) {
	return &SpawnResult{TaskID: "t1", RunID: "r1", Attempt: 1, Created: true}, nil
}

func (f *fakeDriver) ClaimTask(ctx context.Context, tenantID string, queueName string, workerID string, claimTimeout int, qty int) ([]ClaimedTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claimCalls++
	if qty > f.claimQty {
		f.claimQty = qty
	}
	tasks := f.claimed
	f.claimed = nil
	return tasks, nil
}

func (f *fakeDriver) CompleteRun(ctx context.Context, tenantID string, queueName string, runID string, state string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completeCalled = true
	return nil
}

func (f *fakeDriver) ScheduleRun(ctx context.Context, tenantID string, queueName string, runID string, wakeAt time.Time) error {
	return nil
}

func (f *fakeDriver) FailRun(ctx context.Context, tenantID string, queueName string, runID string, reason string, retryAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failCalled = true
	return nil
}

func (f *fakeDriver) SetTaskCheckpointState(ctx context.Context, tenantID string, queueName string, taskID string, stepName string, state string, ownerRun string, extendClaimBy int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setCheckpoint = state
	return nil
}

func (f *fakeDriver) GetTaskCheckpointState(ctx context.Context, tenantID string, queueName string, taskID string, stepName string, includePending int) (*CheckpointState, error) {
	return f.checkpoint, nil
}

func (f *fakeDriver) AwaitEvent(ctx context.Context, tenantID string, queueName string, taskID string, runID string, stepName string, eventName string, timeout *int) (*AwaitEventResult, error) {
	return f.awaitResult, nil
}

func (f *fakeDriver) EmitEvent(ctx context.Context, tenantID string, queueName string, eventName string, payload string) error {
	return nil
}

func (f *fakeDriver) CancelTask(ctx context.Context, tenantID string, queueName string, taskID string) error {
	return nil
}

func (f *fakeDriver) ReleaseWorkerClaims(ctx context.Context, tenantID string, queueName string, workerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releaseCalls++
	return nil
}

func (f *fakeDriver) GetNextAvailableAt(ctx context.Context, tenantID string, queueName string) (*time.Time, error) {
	return nil, nil
}

func (f *fakeDriver) CreateQueueSignalListener(ctx context.Context) (QueueSignalListener, error) {
	return &fakeSignals{}, nil
}

// fakeSignals blocks in WaitForSignal until the context is cancelled.
type fakeSignals struct{}

func (s *fakeSignals) RegisterQueue(ctx context.Context, tenantID string, queueName string) error {
	return nil
}

func (s *fakeSignals) WaitForSignal(ctx context.Context, tenantID string, queueName string, timeout time.Duration) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

func (s *fakeSignals) Close() error { return nil }

func testContext(db Driver) *TaskContext {
	return &TaskContext{
		TenantID:  "tenant",
		TaskID:    "task-1",
		RunID:     "run-1",
		Attempt:   1,
		QueueName: "queue",
		DB:        db,
		Ctx:       context.Background(),
	}
}

func TestStepReturnsCheckpointWithoutExecuting(t *testing.T) {
	db := &fakeDriver{checkpoint: &CheckpointState{State: []byte(`{"value":42}`)}}
	executed := false

	result, err := Step(db2ctx(db), "step1", func() (map[string]int, error) {
		executed = true
		return map[string]int{"value": -1}, nil
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if executed {
		t.Fatal("action must not run when a checkpoint exists")
	}
	if result["value"] != 42 {
		t.Fatalf("expected checkpoint value 42, got %d", result["value"])
	}
}

func db2ctx(db *fakeDriver) *TaskContext { return testContext(db) }

func TestStepExecutesAndPersistsResult(t *testing.T) {
	db := &fakeDriver{}
	executed := false

	result, err := Step(db2ctx(db), "step1", func() (string, error) {
		executed = true
		return "done", nil
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !executed {
		t.Fatal("action must run when no checkpoint exists")
	}
	if result != "done" {
		t.Fatalf("expected 'done', got %q", result)
	}
	if db.setCheckpoint != `"done"` {
		t.Fatalf("expected persisted checkpoint '\"done\"', got %q", db.setCheckpoint)
	}
}

func TestStepReturnsMarshalError(t *testing.T) {
	db := &fakeDriver{}

	_, err := Step(db2ctx(db), "step1", func() (any, error) {
		return func() {}, nil // not JSON-marshalable
	})

	if err == nil {
		t.Fatal("expected a marshal error, got nil")
	}
	if db.setCheckpoint != "" {
		t.Fatal("checkpoint must not be persisted on marshal error")
	}
}

func TestAwaitEventReturnsErrSuspendTaskOnSuspend(t *testing.T) {
	db := &fakeDriver{awaitResult: &AwaitEventResult{ShouldSuspend: true}}

	_, err := AwaitEvent[string](db2ctx(db), "evt", "step1", nil)

	if !errors.Is(err, ErrSuspendTask) {
		t.Fatalf("expected ErrSuspendTask, got %v", err)
	}
}

func TestAwaitEventReturnsPayload(t *testing.T) {
	db := &fakeDriver{awaitResult: &AwaitEventResult{Payload: []byte(`"hello"`)}}

	payload, err := AwaitEvent[string](db2ctx(db), "evt", "step1", nil)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if payload != "hello" {
		t.Fatalf("expected 'hello', got %q", payload)
	}
}

func TestWorkerStartTwiceFails(t *testing.T) {
	db := &fakeDriver{}
	w := NewWorker(WorkerOptions{
		TenantID:    "tenant",
		WorkerID:    "w1",
		QueueName:   "queue",
		Concurrency: 1,
	}, db, map[string]Handler{}, &fakeSignals{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("first Start failed: %v", err)
	}
	if err := w.Start(ctx); err == nil {
		t.Fatal("second Start must return an error")
	}
	w.Stop()
}

func TestWorkerStopWaitsForInFlightAndReleasesClaims(t *testing.T) {
	db := &fakeDriver{
		claimed: []ClaimedTask{{RunID: "r1", TaskID: "t1", Attempt: 1, TaskName: "job"}},
	}

	handlerStarted := make(chan struct{})
	handlerRelease := make(chan struct{})
	var once sync.Once

	registry := map[string]Handler{
		"job": func(ctx *TaskContext) error {
			once.Do(func() { close(handlerStarted) })
			<-handlerRelease
			return nil
		},
	}

	w := NewWorker(WorkerOptions{
		TenantID:    "tenant",
		WorkerID:    "w1",
		QueueName:   "queue",
		Concurrency: 1,
	}, db, registry, &fakeSignals{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	select {
	case <-handlerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}

	stopDone := make(chan struct{})
	go func() {
		w.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		t.Fatal("Stop returned while a task was still in flight")
	case <-time.After(200 * time.Millisecond):
	}

	close(handlerRelease)

	select {
	case <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after the in-flight task finished")
	}

	if db.releaseCalls != 1 {
		t.Fatalf("expected 1 ReleaseWorkerClaims call, got %d", db.releaseCalls)
	}
	if !db.completeCalled {
		t.Fatal("expected CompleteRun to be called for the finished task")
	}
}

func TestWorkerCapsClaimQtyAtRateBurst(t *testing.T) {
	db := &fakeDriver{}

	w := NewWorker(WorkerOptions{
		TenantID:            "tenant",
		WorkerID:            "w1",
		QueueName:           "queue",
		Concurrency:         8,
		MaxTasksPerSecond:   2,
		RateLimitBurstSize:  2,
		ClaimTimeoutInSeconds: 30,
	}, db, map[string]Handler{}, &fakeSignals{})

	ctx, cancel := context.WithCancel(context.Background())

	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Wait until the first claim happened, then stop.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		db.mu.Lock()
		calls := db.claimCalls
		db.mu.Unlock()
		if calls > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	w.Stop()
	cancel()

	if db.claimQty > 2 {
		t.Fatalf("claim qty must be capped at the burst size 2, got %d", db.claimQty)
	}
}

// TestConcurrentRegisterAndWorkerRead exercises the registry race fix:
// run with -race. Registrations on the client must not race with reads
// from the worker's snapshotted registry.
func TestConcurrentRegisterAndWorkerRead(t *testing.T) {
	client := NewClient(&fakeDriver{})

	ctx := context.Background()
	w, err := client.CreateWorker(ctx, WorkerOptions{
		TenantID:    "tenant",
		WorkerID:    "w1",
		QueueName:   "queue",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("CreateWorker failed: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; n < 200; n++ {
				select {
				case <-stop:
					return
				default:
				}
				client.RegisterTask("task", func(ctx *TaskContext) error { return nil })
			}
		}(i)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := 0; n < 200; n++ {
			select {
			case <-stop:
				return
			default:
			}
			_ = w.Registry["task"]
		}
	}()

	wg.Wait()
	close(stop)
}
