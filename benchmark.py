"""
Benchmarking Script for Task Orchestrator
Measures throughput, latency, and reliability metrics
"""

import asyncio
import time
import statistics
from typing import List, Dict
from task_orchestrator import TaskOrchestrator, Task
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BenchmarkMetrics:
    """Collects and analyzes benchmark metrics"""
    
    def __init__(self):
        self.submission_times: List[float] = []
        self.processing_times: List[float] = []
        self.end_to_end_times: List[float] = []
        self.start_time = None
        self.end_time = None
        self.total_tasks = 0
        self.completed_tasks = 0
        self.failed_tasks = 0
        self.retried_tasks = 0
    
    def add_submission_time(self, duration: float):
        self.submission_times.append(duration)
    
    def add_processing_time(self, duration: float):
        self.processing_times.append(duration)
    
    def add_end_to_end_time(self, duration: float):
        self.end_to_end_times.append(duration)
    
    def calculate_statistics(self) -> Dict[str, float]:
        """Calculate statistical metrics"""
        stats = {}
        
        if self.submission_times:
            stats['submission_avg'] = statistics.mean(self.submission_times)
            stats['submission_median'] = statistics.median(self.submission_times)
            stats['submission_p95'] = self._percentile(self.submission_times, 0.95)
            stats['submission_p99'] = self._percentile(self.submission_times, 0.99)
        
        if self.processing_times:
            stats['processing_avg'] = statistics.mean(self.processing_times)
            stats['processing_median'] = statistics.median(self.processing_times)
            stats['processing_p95'] = self._percentile(self.processing_times, 0.95)
            stats['processing_p99'] = self._percentile(self.processing_times, 0.99)
        
        if self.end_to_end_times:
            stats['end_to_end_avg'] = statistics.mean(self.end_to_end_times)
            stats['end_to_end_median'] = statistics.median(self.end_to_end_times)
            stats['end_to_end_p95'] = self._percentile(self.end_to_end_times, 0.95)
            stats['end_to_end_p99'] = self._percentile(self.end_to_end_times, 0.99)
        
        if self.start_time and self.end_time:
            duration = self.end_time - self.start_time
            stats['total_duration'] = duration
            stats['throughput'] = self.completed_tasks / duration if duration > 0 else 0
        
        stats['completion_rate'] = (self.completed_tasks / self.total_tasks * 100) if self.total_tasks > 0 else 0
        stats['retry_rate'] = (self.retried_tasks / self.total_tasks * 100) if self.total_tasks > 0 else 0
        
        return stats
    
    @staticmethod
    def _percentile(data: List[float], percentile: float) -> float:
        """Calculate percentile value"""
        sorted_data = sorted(data)
        index = int(len(sorted_data) * percentile)
        return sorted_data[min(index, len(sorted_data) - 1)]
    
    def print_report(self):
        """Print formatted benchmark report"""
        stats = self.calculate_statistics()
        
        print("\n" + "="*60)
        print("BENCHMARK REPORT")
        print("="*60)
        
        print("\n📊 Overall Statistics:")
        print(f"  Total Tasks:       {self.total_tasks:,}")
        print(f"  Completed:         {self.completed_tasks:,}")
        print(f"  Failed:            {self.failed_tasks:,}")
        print(f"  Retried:           {self.retried_tasks:,}")
        print(f"  Completion Rate:   {stats.get('completion_rate', 0):.2f}%")
        print(f"  Retry Rate:        {stats.get('retry_rate', 0):.2f}%")
        
        print("\n⚡ Throughput:")
        print(f"  Total Duration:    {stats.get('total_duration', 0):.2f}s")
        print(f"  Tasks/Second:      {stats.get('throughput', 0):.2f}")
        
        if 'submission_avg' in stats:
            print("\n📤 Submission Latency:")
            print(f"  Average:           {stats['submission_avg']*1000:.2f}ms")
            print(f"  Median:            {stats['submission_median']*1000:.2f}ms")
            print(f"  95th Percentile:   {stats['submission_p95']*1000:.2f}ms")
            print(f"  99th Percentile:   {stats['submission_p99']*1000:.2f}ms")
        
        if 'processing_avg' in stats:
            print("\n⚙️  Processing Latency:")
            print(f"  Average:           {stats['processing_avg']*1000:.2f}ms")
            print(f"  Median:            {stats['processing_median']*1000:.2f}ms")
            print(f"  95th Percentile:   {stats['processing_p95']*1000:.2f}ms")
            print(f"  99th Percentile:   {stats['processing_p99']*1000:.2f}ms")
        
        if 'end_to_end_avg' in stats:
            print("\n🔄 End-to-End Latency:")
            print(f"  Average:           {stats['end_to_end_avg']*1000:.2f}ms")
            print(f"  Median:            {stats['end_to_end_median']*1000:.2f}ms")
            print(f"  95th Percentile:   {stats['end_to_end_p95']*1000:.2f}ms")
            print(f"  99th Percentile:   {stats['end_to_end_p99']*1000:.2f}ms")
        
        print("\n" + "="*60)


async def benchmark_task_handler(payload: Dict) -> Dict:
    """Benchmark task handler that simulates work"""
    start_time = time.time()
    
    # Simulate processing time (50-150ms)
    import random
    await asyncio.sleep(random.uniform(0.05, 0.15))
    
    # Simulate occasional failures (2% failure rate)
    if random.random() < 0.02:
        raise Exception("Simulated failure for benchmark")
    
    duration = time.time() - start_time
    return {"duration": duration, "status": "completed"}


async def run_throughput_benchmark(num_tasks: int = 10000, max_workers: int = 100):
    """Benchmark high-throughput scenario"""
    logger.info(f"Starting throughput benchmark with {num_tasks} tasks and {max_workers} workers")
    
    metrics = BenchmarkMetrics()
    metrics.total_tasks = num_tasks
    
    # Initialize orchestrator
    orchestrator = TaskOrchestrator(
        redis_url="redis://localhost:6379",
        max_workers=max_workers,
        use_protobuf=True
    )
    
    await orchestrator.connect()
    orchestrator.register_handler("benchmark_task", benchmark_task_handler)
    
    # Start orchestrator
    orchestrator_task = asyncio.create_task(orchestrator.start())
    await asyncio.sleep(1)  # Let workers initialize
    
    # Submit tasks
    logger.info("Submitting tasks...")
    metrics.start_time = time.time()
    
    for i in range(num_tasks):
        submit_start = time.time()
        
        task = Task(
            task_id=None,
            task_type="benchmark_task",
            payload={"index": i, "timestamp": time.time()},
            priority=5,
            max_retries=3
        )
        
        await orchestrator.submit_task(task)
        
        submit_duration = time.time() - submit_start
        metrics.add_submission_time(submit_duration)
        
        if (i + 1) % 1000 == 0:
            logger.info(f"Submitted {i + 1}/{num_tasks} tasks")
    
    logger.info("All tasks submitted. Waiting for completion...")
    
    # Wait for all tasks to complete
    while True:
        queue_size = await orchestrator.get_queue_size()
        orch_metrics = await orchestrator.get_metrics()
        
        completed = orch_metrics.get('completed', 0)
        metrics.completed_tasks = completed
        metrics.retried_tasks = orch_metrics.get('retried', 0)
        metrics.failed_tasks = orch_metrics.get('dead_letter', 0)
        
        if queue_size == 0 and completed >= num_tasks * 0.95:  # 95% completion threshold
            break
        
        logger.info(f"Progress: {completed}/{num_tasks} completed, {queue_size} in queue")
        await asyncio.sleep(2)
    
    metrics.end_time = time.time()
    
    # Get final metrics
    final_metrics = await orchestrator.get_metrics()
    logger.info(f"Final orchestrator metrics: {final_metrics}")
    
    # Cleanup
    await orchestrator.stop()
    orchestrator_task.cancel()
    try:
        await orchestrator_task
    except asyncio.CancelledError:
        pass
    
    await orchestrator.disconnect()
    
    # Print report
    metrics.print_report()
    
    return metrics


async def run_latency_benchmark(num_tasks: int = 1000, max_workers: int = 10):
    """Benchmark latency with lower concurrency"""
    logger.info(f"Starting latency benchmark with {num_tasks} tasks and {max_workers} workers")
    
    metrics = BenchmarkMetrics()
    metrics.total_tasks = num_tasks
    
    # Initialize orchestrator
    orchestrator = TaskOrchestrator(
        redis_url="redis://localhost:6379",
        max_workers=max_workers,
        use_protobuf=True
    )
    
    await orchestrator.connect()
    orchestrator.register_handler("benchmark_task", benchmark_task_handler)
    
    # Start orchestrator
    orchestrator_task = asyncio.create_task(orchestrator.start())
    await asyncio.sleep(1)
    
    # Submit tasks and measure end-to-end latency
    logger.info("Submitting tasks...")
    metrics.start_time = time.time()
    
    task_start_times = {}
    
    for i in range(num_tasks):
        task_id = f"latency_task_{i}"
        task_start_times[task_id] = time.time()
        
        task = Task(
            task_id=task_id,
            task_type="benchmark_task",
            payload={"index": i, "timestamp": time.time()},
            priority=5,
            max_retries=3
        )
        
        await orchestrator.submit_task(task)
    
    logger.info("All tasks submitted. Waiting for completion...")
    
    # Wait for completion
    await asyncio.sleep(10)
    
    metrics.end_time = time.time()
    
    # Get final metrics
    final_metrics = await orchestrator.get_metrics()
    metrics.completed_tasks = final_metrics.get('completed', 0)
    metrics.retried_tasks = final_metrics.get('retried', 0)
    metrics.failed_tasks = final_metrics.get('dead_letter', 0)
    
    # Cleanup
    await orchestrator.stop()
    orchestrator_task.cancel()
    try:
        await orchestrator_task
    except asyncio.CancelledError:
        pass
    
    await orchestrator.disconnect()
    
    # Print report
    metrics.print_report()
    
    return metrics


async def run_serialization_benchmark(num_iterations: int = 10000):
    """Benchmark serialization performance: JSON vs Protocol Buffers"""
    logger.info(f"Starting serialization benchmark with {num_iterations} iterations")
    
    sample_task = Task(
        task_id="benchmark_task",
        task_type="benchmark_type",
        payload={
            "data": "sample_data" * 10,
            "index": 12345,
            "nested": {
                "field1": "value1",
                "field2": [1, 2, 3, 4, 5],
                "field3": {"key": "value"}
            }
        },
        priority=5,
        max_retries=3
    )
    
    # Benchmark JSON
    json_times = []
    json_sizes = []
    
    orchestrator_json = TaskOrchestrator(use_protobuf=False)
    
    for _ in range(num_iterations):
        start = time.time()
        serialized = orchestrator_json._serialize_task(sample_task)
        _ = orchestrator_json._deserialize_task(serialized)
        json_times.append(time.time() - start)
        json_sizes.append(len(serialized))
    
    # Benchmark Protocol Buffers (simulated with pickle)
    proto_times = []
    proto_sizes = []
    
    orchestrator_proto = TaskOrchestrator(use_protobuf=True)
    
    for _ in range(num_iterations):
        start = time.time()
        serialized = orchestrator_proto._serialize_task(sample_task)
        _ = orchestrator_proto._deserialize_task(serialized)
        proto_times.append(time.time() - start)
        proto_sizes.append(len(serialized))
    
    # Calculate statistics
    print("\n" + "="*60)
    print("SERIALIZATION BENCHMARK")
    print("="*60)
    
    print("\n📦 JSON Serialization:")
    print(f"  Average Time:      {statistics.mean(json_times)*1000:.4f}ms")
    print(f"  Average Size:      {statistics.mean(json_sizes):.0f} bytes")
    
    print("\n⚡ Protocol Buffers (Simulated):")
    print(f"  Average Time:      {statistics.mean(proto_times)*1000:.4f}ms")
    print(f"  Average Size:      {statistics.mean(proto_sizes):.0f} bytes")
    
    print("\n📊 Comparison:")
    time_improvement = (1 - statistics.mean(proto_times) / statistics.mean(json_times)) * 100
    size_improvement = (1 - statistics.mean(proto_sizes) / statistics.mean(json_sizes)) * 100
    
    print(f"  Time Improvement:  {time_improvement:.1f}%")
    print(f"  Size Reduction:    {size_improvement:.1f}%")
    
    print("\n" + "="*60)


async def main():
    """Run all benchmarks"""
    print("\n🚀 Starting Distributed Task Orchestrator Benchmarks\n")
    
    # Run serialization benchmark
    print("\n1️⃣  Running Serialization Benchmark...")
    await run_serialization_benchmark(num_iterations=10000)
    
    await asyncio.sleep(2)
    
    # Run latency benchmark
    print("\n2️⃣  Running Latency Benchmark...")
    await run_latency_benchmark(num_tasks=1000, max_workers=10)
    
    await asyncio.sleep(2)
    
    # Run throughput benchmark
    print("\n3️⃣  Running Throughput Benchmark...")
    await run_throughput_benchmark(num_tasks=10000, max_workers=100)
    
    print("\n✅ All benchmarks completed!\n")


if __name__ == "__main__":
    asyncio.run(main())
