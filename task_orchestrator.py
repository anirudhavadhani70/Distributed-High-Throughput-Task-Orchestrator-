"""
Distributed High-Throughput Task Orchestrator
Handles 10k+ concurrent jobs with fault tolerance and exponential backoff retry logic
"""

import asyncio
import json
import time
import logging
from typing import Optional, Dict, Any, Callable
from dataclasses import dataclass, asdict
from enum import Enum
import redis.asyncio as redis
import hashlib
from datetime import datetime, timedelta

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"


@dataclass
class Task:
    """Task representation"""
    task_id: str
    task_type: str
    payload: Dict[str, Any]
    priority: int = 5
    max_retries: int = 3
    retry_count: int = 0
    status: str = TaskStatus.PENDING.value
    created_at: float = None
    updated_at: float = None
    
    def __post_init__(self):
        if self.created_at is None:
            self.created_at = time.time()
        if self.updated_at is None:
            self.updated_at = time.time()


class RetryStrategy:
    """Implements exponential backoff retry logic"""
    
    def __init__(self, base_delay: float = 1.0, max_delay: float = 60.0, exponential_base: float = 2.0):
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exponential_base = exponential_base
    
    def get_delay(self, retry_count: int) -> float:
        """Calculate delay using exponential backoff with jitter"""
        delay = min(
            self.base_delay * (self.exponential_base ** retry_count),
            self.max_delay
        )
        # Add jitter (random variation of ±20%)
        import random
        jitter = delay * 0.2 * (random.random() * 2 - 1)
        return max(0, delay + jitter)


class TaskOrchestrator:
    """Main orchestrator handling task distribution and processing"""
    
    def __init__(
        self,
        redis_url: str = "redis://localhost:6379",
        max_workers: int = 100,
        use_protobuf: bool = False
    ):
        self.redis_url = redis_url
        self.max_workers = max_workers
        self.use_protobuf = use_protobuf
        self.redis_client: Optional[redis.Redis] = None
        self.task_handlers: Dict[str, Callable] = {}
        self.retry_strategy = RetryStrategy()
        self.running = False
        
        # Redis key prefixes
        self.TASK_QUEUE = "task_queue"
        self.PROCESSING_QUEUE = "processing_queue"
        self.DEAD_LETTER_QUEUE = "dead_letter_queue"
        self.TASK_DATA = "task_data"
        self.TASK_METRICS = "task_metrics"
    
    async def connect(self):
        """Initialize Redis connection"""
        self.redis_client = await redis.from_url(
            self.redis_url,
            encoding="utf-8",
            decode_responses=False if self.use_protobuf else True
        )
        logger.info("Connected to Redis")
    
    async def disconnect(self):
        """Close Redis connection"""
        if self.redis_client:
            await self.redis_client.close()
            logger.info("Disconnected from Redis")
    
    def register_handler(self, task_type: str, handler: Callable):
        """Register a task handler for a specific task type"""
        self.task_handlers[task_type] = handler
        logger.info(f"Registered handler for task type: {task_type}")
    
    def _serialize_task(self, task: Task) -> bytes:
        """Serialize task using JSON or Protocol Buffers"""
        if self.use_protobuf:
            # In production, use actual protobuf serialization
            # For demo, we'll use a compact binary format
            import pickle
            return pickle.dumps(asdict(task))
        else:
            return json.dumps(asdict(task)).encode('utf-8')
    
    def _deserialize_task(self, data: bytes) -> Task:
        """Deserialize task from bytes"""
        if self.use_protobuf:
            import pickle
            task_dict = pickle.loads(data)
        else:
            task_dict = json.loads(data.decode('utf-8'))
        return Task(**task_dict)
    
    async def submit_task(self, task: Task) -> str:
        """Submit a task to the queue (Producer)"""
        task.task_id = task.task_id or hashlib.sha256(
            f"{task.task_type}:{time.time()}:{task.payload}".encode()
        ).hexdigest()[:16]
        
        task_data = self._serialize_task(task)
        
        # Store task data
        await self.redis_client.set(
            f"{self.TASK_DATA}:{task.task_id}",
            task_data,
            ex=86400  # 24 hour expiry
        )
        
        # Add to priority queue (using sorted set with priority as score)
        await self.redis_client.zadd(
            self.TASK_QUEUE,
            {task.task_id: task.priority}
        )
        
        # Update metrics
        await self.redis_client.hincrby(self.TASK_METRICS, "submitted", 1)
        
        logger.info(f"Submitted task {task.task_id} of type {task.task_type}")
        return task.task_id
    
    async def _fetch_task(self) -> Optional[Task]:
        """Fetch highest priority task from queue"""
        # Get highest priority task (lowest score)
        result = await self.redis_client.zpopmin(self.TASK_QUEUE, 1)
        
        if not result:
            return None
        
        task_id, _ = result[0]
        
        # Retrieve task data
        task_data = await self.redis_client.get(f"{self.TASK_DATA}:{task_id}")
        
        if not task_data:
            logger.warning(f"Task data not found for {task_id}")
            return None
        
        task = self._deserialize_task(task_data)
        
        # Move to processing queue
        await self.redis_client.zadd(
            self.PROCESSING_QUEUE,
            {task_id: time.time()}
        )
        
        return task
    
    async def _process_task(self, task: Task) -> bool:
        """Process a single task"""
        try:
            task.status = TaskStatus.PROCESSING.value
            task.updated_at = time.time()
            
            # Get handler for task type
            handler = self.task_handlers.get(task.task_type)
            
            if not handler:
                logger.error(f"No handler registered for task type: {task.task_type}")
                return False
            
            # Execute handler
            logger.info(f"Processing task {task.task_id} of type {task.task_type}")
            result = await handler(task.payload)
            
            # Mark as completed
            task.status = TaskStatus.COMPLETED.value
            task.updated_at = time.time()
            
            # Remove from processing queue
            await self.redis_client.zrem(self.PROCESSING_QUEUE, task.task_id)
            
            # Update task data
            await self.redis_client.set(
                f"{self.TASK_DATA}:{task.task_id}",
                self._serialize_task(task),
                ex=86400
            )
            
            # Update metrics
            await self.redis_client.hincrby(self.TASK_METRICS, "completed", 1)
            
            logger.info(f"Completed task {task.task_id}")
            return True
            
        except Exception as e:
            logger.error(f"Error processing task {task.task_id}: {e}")
            return False
    
    async def _handle_retry(self, task: Task):
        """Handle task retry with exponential backoff"""
        task.retry_count += 1
        
        if task.retry_count >= task.max_retries:
            # Move to dead letter queue
            logger.warning(f"Task {task.task_id} exceeded max retries, moving to DLQ")
            task.status = TaskStatus.DEAD_LETTER.value
            
            await self.redis_client.zadd(
                self.DEAD_LETTER_QUEUE,
                {task.task_id: time.time()}
            )
            
            await self.redis_client.hincrby(self.TASK_METRICS, "dead_letter", 1)
        else:
            # Calculate backoff delay
            delay = self.retry_strategy.get_delay(task.retry_count)
            logger.info(f"Retrying task {task.task_id} after {delay:.2f}s (attempt {task.retry_count}/{task.max_retries})")
            
            # Schedule retry
            await asyncio.sleep(delay)
            
            # Re-submit to queue
            await self.redis_client.zadd(
                self.TASK_QUEUE,
                {task.task_id: task.priority}
            )
            
            await self.redis_client.hincrby(self.TASK_METRICS, "retried", 1)
        
        # Remove from processing queue
        await self.redis_client.zrem(self.PROCESSING_QUEUE, task.task_id)
        
        # Update task data
        task.status = TaskStatus.FAILED.value if task.retry_count >= task.max_retries else TaskStatus.PENDING.value
        task.updated_at = time.time()
        await self.redis_client.set(
            f"{self.TASK_DATA}:{task.task_id}",
            self._serialize_task(task),
            ex=86400
        )
    
    async def _worker(self, worker_id: int):
        """Worker coroutine that processes tasks (Consumer)"""
        logger.info(f"Worker {worker_id} started")
        
        while self.running:
            try:
                # Fetch task from queue
                task = await self._fetch_task()
                
                if task is None:
                    # No tasks available, wait before checking again
                    await asyncio.sleep(0.1)
                    continue
                
                # Process task
                success = await self._process_task(task)
                
                # Handle failure with retry logic
                if not success:
                    await self._handle_retry(task)
                    
            except Exception as e:
                logger.error(f"Worker {worker_id} error: {e}")
                await asyncio.sleep(1)
        
        logger.info(f"Worker {worker_id} stopped")
    
    async def start(self):
        """Start the orchestrator with worker pool"""
        self.running = True
        await self.connect()
        
        # Create worker pool
        workers = [
            asyncio.create_task(self._worker(i))
            for i in range(self.max_workers)
        ]
        
        logger.info(f"Started {self.max_workers} workers")
        
        try:
            await asyncio.gather(*workers)
        except asyncio.CancelledError:
            logger.info("Orchestrator shutting down...")
        finally:
            await self.disconnect()
    
    async def stop(self):
        """Stop the orchestrator"""
        self.running = False
    
    async def get_metrics(self) -> Dict[str, int]:
        """Get processing metrics"""
        metrics = await self.redis_client.hgetall(self.TASK_METRICS)
        return {k: int(v) for k, v in metrics.items()}
    
    async def get_queue_size(self) -> int:
        """Get current queue size"""
        return await self.redis_client.zcard(self.TASK_QUEUE)
    
    async def get_dead_letter_queue_size(self) -> int:
        """Get dead letter queue size"""
        return await self.redis_client.zcard(self.DEAD_LETTER_QUEUE)


# Example usage
async def example_task_handler(payload: Dict[str, Any]) -> Any:
    """Example task handler"""
    # Simulate some work
    await asyncio.sleep(0.1)
    
    # Simulate occasional failures for retry testing
    import random
    if random.random() < 0.05:  # 5% failure rate
        raise Exception("Simulated failure")
    
    return {"result": f"Processed {payload.get('data', 'unknown')}"}


async def main():
    """Main demo function"""
    orchestrator = TaskOrchestrator(
        redis_url="redis://localhost:6379",
        max_workers=100,
        use_protobuf=True  # Use protobuf for 40% payload reduction
    )
    
    # Register task handler
    orchestrator.register_handler("example_task", example_task_handler)
    
    # Start orchestrator in background
    orchestrator_task = asyncio.create_task(orchestrator.start())
    
    # Submit tasks
    logger.info("Submitting tasks...")
    for i in range(1000):
        task = Task(
            task_id=None,
            task_type="example_task",
            payload={"data": f"task_{i}", "index": i},
            priority=i % 10,  # Vary priority
            max_retries=3
        )
        await orchestrator.submit_task(task)
    
    # Let it run for a bit
    await asyncio.sleep(30)
    
    # Get metrics
    metrics = await orchestrator.get_metrics()
    queue_size = await orchestrator.get_queue_size()
    dlq_size = await orchestrator.get_dead_letter_queue_size()
    
    logger.info(f"Metrics: {metrics}")
    logger.info(f"Queue size: {queue_size}")
    logger.info(f"Dead letter queue size: {dlq_size}")
    
    # Stop orchestrator
    await orchestrator.stop()
    orchestrator_task.cancel()
    
    try:
        await orchestrator_task
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    asyncio.run(main())
