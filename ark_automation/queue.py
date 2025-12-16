"""
Task Queue - Async background task processing.
"""

import asyncio
import functools
import json
import logging
import pickle
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    RETRYING = "retrying"


@dataclass
class TaskResult:
    """Result of a task execution."""
    task_id: str
    status: TaskStatus
    result: Any = None
    error: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    retries: int = 0


@dataclass
class TaskConfig:
    """Configuration for a task."""
    retries: int = 3
    timeout: float = 30.0
    retry_delay: float = 1.0
    retry_backoff: float = 2.0
    max_retry_delay: float = 60.0


class TaskQueue:
    """
    Simple async task queue for background processing.
    
    Usage:
        queue = TaskQueue()
        
        @queue.task(retries=3)
        async def send_email(to: str, subject: str):
            # ... send email
            pass
        
        # Enqueue task
        task_id = await send_email.delay(to="user@example.com", subject="Hello")
        
        # Check status
        result = await queue.get_result(task_id)
    """

    def __init__(self, redis_url: Optional[str] = None):
        self.redis_url = redis_url
        self._tasks: dict[str, Callable] = {}
        self._results: dict[str, TaskResult] = {}
        self._queue: asyncio.Queue = asyncio.Queue()
        self._workers: list[asyncio.Task] = []
        self._running = False

    def task(
        self,
        retries: int = 3,
        timeout: float = 30.0,
        retry_delay: float = 1.0,
    ):
        """Decorator to register a task."""
        config = TaskConfig(
            retries=retries,
            timeout=timeout,
            retry_delay=retry_delay,
        )

        def decorator(func: Callable):
            task_name = f"{func.__module__}.{func.__name__}"
            self._tasks[task_name] = (func, config)

            @functools.wraps(func)
            async def wrapper(*args, **kwargs):
                return await func(*args, **kwargs)

            async def delay(*args, **kwargs) -> str:
                """Enqueue the task for background processing."""
                task_id = str(uuid.uuid4())
                await self._enqueue(task_id, task_name, args, kwargs)
                return task_id

            wrapper.delay = delay
            wrapper.task_name = task_name
            return wrapper

        return decorator

    async def _enqueue(
        self,
        task_id: str,
        task_name: str,
        args: tuple,
        kwargs: dict,
    ) -> None:
        """Add task to queue."""
        self._results[task_id] = TaskResult(
            task_id=task_id,
            status=TaskStatus.PENDING,
        )
        
        await self._queue.put({
            "id": task_id,
            "name": task_name,
            "args": args,
            "kwargs": kwargs,
            "retry": 0,
        })
        
        logger.info(f"Enqueued task {task_id}: {task_name}")

    async def _worker(self, worker_id: int) -> None:
        """Worker coroutine that processes tasks."""
        logger.info(f"Worker {worker_id} started")
        
        while self._running:
            try:
                # Wait for task with timeout
                try:
                    task_data = await asyncio.wait_for(
                        self._queue.get(),
                        timeout=1.0,
                    )
                except asyncio.TimeoutError:
                    continue

                task_id = task_data["id"]
                task_name = task_data["name"]
                args = task_data["args"]
                kwargs = task_data["kwargs"]
                retry = task_data["retry"]

                if task_name not in self._tasks:
                    logger.error(f"Unknown task: {task_name}")
                    self._results[task_id].status = TaskStatus.FAILED
                    self._results[task_id].error = f"Unknown task: {task_name}"
                    continue

                func, config = self._tasks[task_name]

                # Update status
                self._results[task_id].status = TaskStatus.RUNNING
                self._results[task_id].started_at = datetime.utcnow()
                self._results[task_id].retries = retry

                logger.info(f"Worker {worker_id} executing {task_name} (attempt {retry + 1})")

                try:
                    # Execute with timeout
                    result = await asyncio.wait_for(
                        func(*args, **kwargs),
                        timeout=config.timeout,
                    )
                    
                    self._results[task_id].status = TaskStatus.SUCCESS
                    self._results[task_id].result = result
                    self._results[task_id].completed_at = datetime.utcnow()
                    
                    logger.info(f"Task {task_id} completed successfully")

                except asyncio.TimeoutError:
                    await self._handle_failure(
                        task_data, config, "Task timed out"
                    )

                except Exception as e:
                    await self._handle_failure(
                        task_data, config, str(e)
                    )

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Worker {worker_id} error: {e}")

        logger.info(f"Worker {worker_id} stopped")

    async def _handle_failure(
        self,
        task_data: dict,
        config: TaskConfig,
        error: str,
    ) -> None:
        """Handle task failure with retry logic."""
        task_id = task_data["id"]
        retry = task_data["retry"]

        if retry < config.retries:
            # Schedule retry
            delay = min(
                config.retry_delay * (config.retry_backoff ** retry),
                config.max_retry_delay,
            )
            
            self._results[task_id].status = TaskStatus.RETRYING
            logger.warning(f"Task {task_id} failed, retrying in {delay}s: {error}")
            
            await asyncio.sleep(delay)
            task_data["retry"] = retry + 1
            await self._queue.put(task_data)
        else:
            # Final failure
            self._results[task_id].status = TaskStatus.FAILED
            self._results[task_id].error = error
            self._results[task_id].completed_at = datetime.utcnow()
            logger.error(f"Task {task_id} failed permanently: {error}")

    async def get_result(self, task_id: str) -> Optional[TaskResult]:
        """Get the result of a task."""
        return self._results.get(task_id)

    async def wait_for_result(
        self,
        task_id: str,
        timeout: float = 60.0,
        poll_interval: float = 0.1,
    ) -> TaskResult:
        """Wait for a task to complete."""
        start = asyncio.get_event_loop().time()
        
        while True:
            result = self._results.get(task_id)
            
            if result and result.status in (TaskStatus.SUCCESS, TaskStatus.FAILED):
                return result
            
            if asyncio.get_event_loop().time() - start > timeout:
                raise TimeoutError(f"Task {task_id} did not complete in {timeout}s")
            
            await asyncio.sleep(poll_interval)

    async def start(self, num_workers: int = 4) -> None:
        """Start the task queue workers."""
        if self._running:
            return
        
        self._running = True
        
        for i in range(num_workers):
            worker = asyncio.create_task(self._worker(i))
            self._workers.append(worker)
        
        logger.info(f"Started {num_workers} workers")

    async def stop(self) -> None:
        """Stop all workers gracefully."""
        self._running = False
        
        for worker in self._workers:
            worker.cancel()
        
        await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        
        logger.info("All workers stopped")

    @property
    def pending_count(self) -> int:
        """Number of tasks waiting in queue."""
        return self._queue.qsize()


# Convenience decorator for standalone use
def task(
    queue: Optional[TaskQueue] = None,
    retries: int = 3,
    timeout: float = 30.0,
):
    """Standalone task decorator."""
    _queue = queue or TaskQueue()
    return _queue.task(retries=retries, timeout=timeout)
