package sqlflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
)

type Handler func(ctx *TaskContext) error

type Worker struct {
	Options     WorkerOptions
	DB          Driver
	Registry    map[string]Handler
	semaphore   chan struct{}
	cancel      context.CancelFunc
	rateLimiter *rate.Limiter
	rateBurst   int
	signals     QueueSignalListener
	started     atomic.Bool
	wg          sync.WaitGroup
}

type QueueSignalListener interface {
	RegisterQueue(
		ctx context.Context,
		tenantID string,
		queueName string,
	) error

	WaitForSignal(
		ctx context.Context,
		tenantID string,
		queueName string,
		timeout time.Duration,
	) (bool, error)

	Close() error
}

func NewWorker(
	opts WorkerOptions,
	db Driver,
	registry map[string]Handler,
	signals QueueSignalListener,
) *Worker {

	var limiter *rate.Limiter

	if opts.MaxTasksPerSecond > 0 {
		burst := opts.RateLimitBurstSize
		if burst <= 0 {
			burst = opts.MaxTasksPerSecond
		}
		limiter = rate.NewLimiter(
			rate.Limit(opts.MaxTasksPerSecond),
			burst,
		)
	}

	if opts.ClaimTimeoutInSeconds <= 0 {
		opts.ClaimTimeoutInSeconds = 300
	}

	if opts.Concurrency <= 0 {
		opts.Concurrency = 1
	}

	// The worker reads its own copy of the registry; the caller must not
	// mutate the map after handing it over (Client.CreateWorker snapshots it).
	registryCopy := make(map[string]Handler, len(registry))
	for name, handler := range registry {
		registryCopy[name] = handler
	}

	burst := 0
	if limiter != nil {
		burst = opts.RateLimitBurstSize
		if burst <= 0 {
			burst = opts.MaxTasksPerSecond
		}
	}

	return &Worker{
		Options:     opts,
		DB:          db,
		Registry:    registryCopy,
		signals:     signals,
		rateLimiter: limiter,
		rateBurst:   burst,
		semaphore: make(
			chan struct{},
			opts.Concurrency,
		),
	}
}

func (w *Worker) Start(ctx context.Context) error {
	if !w.started.CompareAndSwap(false, true) {
		return fmt.Errorf("worker %s is already running", w.Options.WorkerID)
	}

	workerCtx, cancel := context.WithCancel(ctx)

	if err := w.signals.RegisterQueue(
		workerCtx,
		w.Options.TenantID,
		w.Options.QueueName,
	); err != nil {
		cancel()
		w.started.Store(false)
		return fmt.Errorf(
			"register queue signaling for %q (tenant: %s): %w",
			w.Options.QueueName,
			w.Options.TenantID,
			err,
		)
	}

	w.cancel = cancel

	log.Printf(
		"Worker %s started for tenant %q on queue %q",
		w.Options.WorkerID,
		w.Options.TenantID,
		w.Options.QueueName,
	)

	go func() {
		defer w.started.Store(false)
		w.pollLoop(workerCtx)
	}()

	return nil
}

func (w *Worker) Stop() {
	if w.cancel != nil {
		w.cancel()
	}

	// Wait for in-flight task handlers to finish before releasing claims.
	w.wg.Wait()

	// Best-effort release of remaining claims so runs become available again
	// immediately instead of waiting for the claim lease to expire.
	releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer releaseCancel()
	if err := w.DB.ReleaseWorkerClaims(releaseCtx, w.Options.TenantID, w.Options.QueueName, w.Options.WorkerID); err != nil {
		log.Printf("[WARN] Failed to release worker claims for %s: %v", w.Options.WorkerID, err)
	}
}

func (w *Worker) pollLoop(ctx context.Context) {
	queueMayContainWork := true
	reconciliationInterval := time.Minute

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if !queueMayContainWork {
			delay := reconciliationInterval
			skipWait := false

			nextAvailableAt, err := w.DB.GetNextAvailableAt(ctx, w.Options.TenantID, w.Options.QueueName)

			if err != nil {
				log.Printf(
					"[WARN] Failed to retrieve next available time: %v",
					err,
				)
			} else if nextAvailableAt != nil {

				timeUntilNextJob := time.Until(*nextAvailableAt)

				if timeUntilNextJob <= 0 {
					skipWait = true
				} else if timeUntilNextJob < delay {
					delay = timeUntilNextJob
				}
			}

			if !skipWait && delay > 0 {
				_, err := w.signals.WaitForSignal(ctx, w.Options.TenantID, w.Options.QueueName, delay)

				if err != nil {
					if ctx.Err() != nil {
						return
					}
					log.Printf("[ERROR] Signal wait failed: %v", err)
					time.Sleep(time.Second)
					continue
				}
			}

			queueMayContainWork = true
		}

		availableCapacity := cap(w.semaphore) - len(w.semaphore)
		if availableCapacity <= 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		claimQty := availableCapacity
		if w.rateLimiter != nil {
			// WaitN fails immediately when claimQty exceeds the burst size,
			// which would cause a hot loop. Cap at the burst size instead.
			if claimQty > w.rateBurst {
				claimQty = w.rateBurst
			}
			err := w.rateLimiter.WaitN(ctx, claimQty)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				continue
			}
		}

		tasks, err := w.DB.ClaimTask(
			ctx,
			w.Options.TenantID,
			w.Options.QueueName,
			w.Options.WorkerID,
			w.Options.ClaimTimeoutInSeconds,
			claimQty,
		)

		if err != nil {
			log.Printf("[ERROR] Error claiming tasks: %v", err)
			queueMayContainWork = false
			time.Sleep(time.Second)
			continue
		}

		if len(tasks) == 0 {
			queueMayContainWork = false
			continue
		}

		for _, task := range tasks {
			select {
			case w.semaphore <- struct{}{}:
			case <-ctx.Done():
				// Shutdown requested; remaining claimed tasks are released
				// via Stop() -> ReleaseWorkerClaims or expire with the lease.
				return
			}
			taskCopy := task

			w.wg.Add(1)
			go func() {
				defer w.wg.Done()
				defer func() {
					<-w.semaphore
				}()
				w.processTask(ctx, taskCopy)
			}()
		}

		queueMayContainWork = len(tasks) == claimQty
	}
}

func (w *Worker) processTask(ctx context.Context, task ClaimedTask) {

	// Terminal state transitions must survive worker shutdown: use a
	// detached context with a bounded timeout for Complete/FailRun.
	persistCtx, persistCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer persistCancel()

	handler, exists := w.Registry[task.TaskName]
	if !exists {
		log.Printf("Task %s is not registered", task.TaskName)

		if err := w.DB.FailRun(persistCtx, w.Options.TenantID, w.Options.QueueName, task.RunID, `{"error":"unregistered"}`, time.Now().Add(5*time.Minute)); err != nil {
			log.Printf("[ERROR] Failed to persist failure for unregistered task %s: %v", task.TaskID, err)
		}
		return
	}

	taskCtx := &TaskContext{
		TenantID:  w.Options.TenantID,
		TaskID:    task.TaskID,
		RunID:     task.RunID,
		Attempt:   task.Attempt,
		QueueName: w.Options.QueueName,
		DB:        w.DB,
		Ctx:       ctx,
		RawParams: task.Params,
	}

	err := handler(taskCtx)

	if errors.Is(err, ErrSuspendTask) {
		log.Printf("Task %s suspended", task.TaskID)
		return
	} else if err != nil {
		log.Printf("Task %s failed: %v", task.TaskID, err)
		retryAt := time.Now().Add(time.Duration(taskCtx.Attempt*taskCtx.Attempt) * time.Minute)
		errorDetails, _ := json.Marshal(map[string]string{"error": err.Error()})
		if err := w.DB.FailRun(persistCtx, w.Options.TenantID, w.Options.QueueName, task.RunID, string(errorDetails), retryAt); err != nil {
			log.Printf("[ERROR] Failed to persist failure for task %s: %v", task.TaskID, err)
		}
		return
	}

	if err := w.DB.CompleteRun(persistCtx, w.Options.TenantID, w.Options.QueueName, task.RunID, "succeeded"); err != nil {
		log.Printf("[ERROR] Failed to persist completion for task %s: %v", task.TaskID, err)
	}
}