package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
)

// TaskStatus represents the status of a task
type TaskStatus string

const (
	StatusPending    TaskStatus = "pending"
	StatusProcessing TaskStatus = "processing"
	StatusCompleted  TaskStatus = "completed"
	StatusFailed     TaskStatus = "failed"
	StatusDeadLetter TaskStatus = "dead_letter"
)

// Task represents a task to be processed
type Task struct {
	TaskID     string                 `json:"task_id"`
	TaskType   string                 `json:"task_type"`
	Payload    map[string]interface{} `json:"payload"`
	Priority   int                    `json:"priority"`
	MaxRetries int                    `json:"max_retries"`
	RetryCount int                    `json:"retry_count"`
	Status     TaskStatus             `json:"status"`
	CreatedAt  float64                `json:"created_at"`
	UpdatedAt  float64                `json:"updated_at"`
}

// TaskHandler is a function that processes a task
type TaskHandler func(ctx context.Context, payload map[string]interface{}) error

// RetryStrategy implements exponential backoff
type RetryStrategy struct {
	BaseDelay       time.Duration
	MaxDelay        time.Duration
	ExponentialBase float64
}

// GetDelay calculates the delay for a retry with exponential backoff and jitter
func (rs *RetryStrategy) GetDelay(retryCount int) time.Duration {
	delay := float64(rs.BaseDelay) * math.Pow(rs.ExponentialBase, float64(retryCount))
	if delay > float64(rs.MaxDelay) {
		delay = float64(rs.MaxDelay)
	}

	// Add jitter (±20%)
	jitter := delay * 0.2 * (rand.Float64()*2 - 1)
	finalDelay := time.Duration(delay + jitter)

	if finalDelay < 0 {
		finalDelay = 0
	}

	return finalDelay
}

// TaskOrchestrator manages task distribution and processing
type TaskOrchestrator struct {
	redisClient   *redis.Client
	maxWorkers    int
	taskHandlers  map[string]TaskHandler
	retryStrategy *RetryStrategy
	running       bool
	wg            sync.WaitGroup
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.RWMutex

	// Redis key constants
	taskQueue       string
	processingQueue string
	deadLetterQueue string
	taskData        string
	taskMetrics     string
}

// NewTaskOrchestrator creates a new task orchestrator
func NewTaskOrchestrator(redisAddr string, maxWorkers int) *TaskOrchestrator {
	ctx, cancel := context.WithCancel(context.Background())

	return &TaskOrchestrator{
		redisClient: redis.NewClient(&redis.Options{
			Addr:         redisAddr,
			PoolSize:     maxWorkers * 2,
			MinIdleConns: maxWorkers,
		}),
		maxWorkers:    maxWorkers,
		taskHandlers:  make(map[string]TaskHandler),
		retryStrategy: &RetryStrategy{
			BaseDelay:       1 * time.Second,
			MaxDelay:        60 * time.Second,
			ExponentialBase: 2.0,
		},
		ctx:             ctx,
		cancel:          cancel,
		taskQueue:       "task_queue",
		processingQueue: "processing_queue",
		deadLetterQueue: "dead_letter_queue",
		taskData:        "task_data",
		taskMetrics:     "task_metrics",
	}
}

// Connect establishes connection to Redis
func (to *TaskOrchestrator) Connect() error {
	_, err := to.redisClient.Ping(to.ctx).Result()
	if err != nil {
		return fmt.Errorf("failed to connect to Redis: %w", err)
	}
	log.Println("Connected to Redis")
	return nil
}

// Disconnect closes the Redis connection
func (to *TaskOrchestrator) Disconnect() error {
	return to.redisClient.Close()
}

// RegisterHandler registers a task handler for a specific task type
func (to *TaskOrchestrator) RegisterHandler(taskType string, handler TaskHandler) {
	to.mu.Lock()
	defer to.mu.Unlock()
	to.taskHandlers[taskType] = handler
	log.Printf("Registered handler for task type: %s\n", taskType)
}

// SubmitTask submits a task to the queue
func (to *TaskOrchestrator) SubmitTask(task *Task) (string, error) {
	if task.TaskID == "" {
		task.TaskID = fmt.Sprintf("%d_%d", time.Now().UnixNano(), rand.Int63())
	}

	now := float64(time.Now().Unix())
	task.CreatedAt = now
	task.UpdatedAt = now
	task.Status = StatusPending

	// Serialize task
	taskData, err := json.Marshal(task)
	if err != nil {
		return "", fmt.Errorf("failed to serialize task: %w", err)
	}

	// Store task data
	err = to.redisClient.Set(
		to.ctx,
		fmt.Sprintf("%s:%s", to.taskData, task.TaskID),
		taskData,
		24*time.Hour,
	).Err()
	if err != nil {
		return "", fmt.Errorf("failed to store task data: %w", err)
	}

	// Add to priority queue
	err = to.redisClient.ZAdd(to.ctx, to.taskQueue, &redis.Z{
		Score:  float64(task.Priority),
		Member: task.TaskID,
	}).Err()
	if err != nil {
		return "", fmt.Errorf("failed to add task to queue: %w", err)
	}

	// Update metrics
	to.redisClient.HIncrBy(to.ctx, to.taskMetrics, "submitted", 1)

	log.Printf("Submitted task %s of type %s\n", task.TaskID, task.TaskType)
	return task.TaskID, nil
}

// fetchTask retrieves the highest priority task from the queue
func (to *TaskOrchestrator) fetchTask() (*Task, error) {
	// Get highest priority task (lowest score)
	result, err := to.redisClient.ZPopMin(to.ctx, to.taskQueue, 1).Result()
	if err == redis.Nil || len(result) == 0 {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to fetch task: %w", err)
	}

	taskID := result[0].Member.(string)

	// Retrieve task data
	taskData, err := to.redisClient.Get(
		to.ctx,
		fmt.Sprintf("%s:%s", to.taskData, taskID),
	).Bytes()
	if err == redis.Nil {
		log.Printf("Task data not found for %s\n", taskID)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get task data: %w", err)
	}

	var task Task
	if err := json.Unmarshal(taskData, &task); err != nil {
		return nil, fmt.Errorf("failed to deserialize task: %w", err)
	}

	// Move to processing queue
	to.redisClient.ZAdd(to.ctx, to.processingQueue, &redis.Z{
		Score:  float64(time.Now().Unix()),
		Member: taskID,
	})

	return &task, nil
}

// processTask processes a single task
func (to *TaskOrchestrator) processTask(task *Task) error {
	task.Status = StatusProcessing
	task.UpdatedAt = float64(time.Now().Unix())

	// Get handler
	to.mu.RLock()
	handler, exists := to.taskHandlers[task.TaskType]
	to.mu.RUnlock()

	if !exists {
		return fmt.Errorf("no handler registered for task type: %s", task.TaskType)
	}

	// Execute handler
	log.Printf("Processing task %s of type %s\n", task.TaskID, task.TaskType)
	if err := handler(to.ctx, task.Payload); err != nil {
		return err
	}

	// Mark as completed
	task.Status = StatusCompleted
	task.UpdatedAt = float64(time.Now().Unix())

	// Remove from processing queue
	to.redisClient.ZRem(to.ctx, to.processingQueue, task.TaskID)

	// Update task data
	taskData, _ := json.Marshal(task)
	to.redisClient.Set(
		to.ctx,
		fmt.Sprintf("%s:%s", to.taskData, task.TaskID),
		taskData,
		24*time.Hour,
	)

	// Update metrics
	to.redisClient.HIncrBy(to.ctx, to.taskMetrics, "completed", 1)

	log.Printf("Completed task %s\n", task.TaskID)
	return nil
}

// handleRetry handles task retry with exponential backoff
func (to *TaskOrchestrator) handleRetry(task *Task) {
	task.RetryCount++

	if task.RetryCount >= task.MaxRetries {
		// Move to dead letter queue
		log.Printf("Task %s exceeded max retries, moving to DLQ\n", task.TaskID)
		task.Status = StatusDeadLetter

		to.redisClient.ZAdd(to.ctx, to.deadLetterQueue, &redis.Z{
			Score:  float64(time.Now().Unix()),
			Member: task.TaskID,
		})

		to.redisClient.HIncrBy(to.ctx, to.taskMetrics, "dead_letter", 1)
	} else {
		// Calculate backoff delay
		delay := to.retryStrategy.GetDelay(task.RetryCount)
		log.Printf("Retrying task %s after %v (attempt %d/%d)\n",
			task.TaskID, delay, task.RetryCount, task.MaxRetries)

		// Schedule retry
		time.Sleep(delay)

		// Re-submit to queue
		to.redisClient.ZAdd(to.ctx, to.taskQueue, &redis.Z{
			Score:  float64(task.Priority),
			Member: task.TaskID,
		})

		to.redisClient.HIncrBy(to.ctx, to.taskMetrics, "retried", 1)
	}

	// Remove from processing queue
	to.redisClient.ZRem(to.ctx, to.processingQueue, task.TaskID)

	// Update task data
	if task.RetryCount >= task.MaxRetries {
		task.Status = StatusFailed
	} else {
		task.Status = StatusPending
	}
	task.UpdatedAt = float64(time.Now().Unix())

	taskData, _ := json.Marshal(task)
	to.redisClient.Set(
		to.ctx,
		fmt.Sprintf("%s:%s", to.taskData, task.TaskID),
		taskData,
		24*time.Hour,
	)
}

// worker is a worker goroutine that processes tasks
func (to *TaskOrchestrator) worker(workerID int) {
	defer to.wg.Done()
	log.Printf("Worker %d started\n", workerID)

	for {
		select {
		case <-to.ctx.Done():
			log.Printf("Worker %d stopped\n", workerID)
			return
		default:
			// Fetch task
			task, err := to.fetchTask()
			if err != nil {
				log.Printf("Worker %d error fetching task: %v\n", workerID, err)
				time.Sleep(1 * time.Second)
				continue
			}

			if task == nil {
				// No tasks available
				time.Sleep(100 * time.Millisecond)
				continue
			}

			// Process task
			if err := to.processTask(task); err != nil {
				log.Printf("Worker %d error processing task %s: %v\n", workerID, task.TaskID, err)
				to.handleRetry(task)
			}
		}
	}
}

// Start starts the orchestrator with worker pool
func (to *TaskOrchestrator) Start() {
	to.running = true

	// Start worker pool
	for i := 0; i < to.maxWorkers; i++ {
		to.wg.Add(1)
		go to.worker(i)
	}

	log.Printf("Started %d workers\n", to.maxWorkers)
}

// Stop stops the orchestrator
func (to *TaskOrchestrator) Stop() {
	log.Println("Stopping orchestrator...")
	to.running = false
	to.cancel()
	to.wg.Wait()
	log.Println("Orchestrator stopped")
}

// GetMetrics returns processing metrics
func (to *TaskOrchestrator) GetMetrics() (map[string]int64, error) {
	metrics, err := to.redisClient.HGetAll(to.ctx, to.taskMetrics).Result()
	if err != nil {
		return nil, err
	}

	result := make(map[string]int64)
	for k, v := range metrics {
		var val int64
		fmt.Sscanf(v, "%d", &val)
		result[k] = val
	}

	return result, nil
}

// GetQueueSize returns the current queue size
func (to *TaskOrchestrator) GetQueueSize() (int64, error) {
	return to.redisClient.ZCard(to.ctx, to.taskQueue).Result()
}

// GetDeadLetterQueueSize returns the dead letter queue size
func (to *TaskOrchestrator) GetDeadLetterQueueSize() (int64, error) {
	return to.redisClient.ZCard(to.ctx, to.deadLetterQueue).Result()
}

// Example task handler
func exampleTaskHandler(ctx context.Context, payload map[string]interface{}) error {
	// Simulate work
	time.Sleep(100 * time.Millisecond)

	// Simulate occasional failures (5% failure rate)
	if rand.Float64() < 0.05 {
		return fmt.Errorf("simulated failure")
	}

	return nil
}

func main() {
	// Initialize orchestrator
	orchestrator := NewTaskOrchestrator("localhost:6379", 100)

	// Connect to Redis
	if err := orchestrator.Connect(); err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer orchestrator.Disconnect()

	// Register task handler
	orchestrator.RegisterHandler("example_task", exampleTaskHandler)

	// Start orchestrator
	orchestrator.Start()

	// Submit tasks
	log.Println("Submitting tasks...")
	for i := 0; i < 1000; i++ {
		task := &Task{
			TaskType: "example_task",
			Payload: map[string]interface{}{
				"data":  fmt.Sprintf("task_%d", i),
				"index": i,
			},
			Priority:   i % 10,
			MaxRetries: 3,
		}
		orchestrator.SubmitTask(task)
	}

	// Let it run for a bit
	time.Sleep(30 * time.Second)

	// Get metrics
	metrics, _ := orchestrator.GetMetrics()
	queueSize, _ := orchestrator.GetQueueSize()
	dlqSize, _ := orchestrator.GetDeadLetterQueueSize()

	log.Printf("Metrics: %v\n", metrics)
	log.Printf("Queue size: %d\n", queueSize)
	log.Printf("Dead letter queue size: %d\n", dlqSize)

	// Stop orchestrator
	orchestrator.Stop()
}
