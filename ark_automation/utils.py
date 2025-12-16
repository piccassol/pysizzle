"""
Utility helpers for automation workflows.
"""

import asyncio
import hashlib
import hmac
import logging
import time
from functools import wraps
from typing import Any, Callable, Optional, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


class RateLimiter:
    """
    Token bucket rate limiter for API calls.
    
    Usage:
        limiter = RateLimiter(requests_per_second=10)
        
        async with limiter:
            await make_api_call()
    """

    def __init__(
        self,
        requests_per_second: float = 10.0,
        burst: Optional[int] = None,
    ):
        self.rate = requests_per_second
        self.burst = burst or int(requests_per_second)
        self.tokens = float(self.burst)
        self.last_update = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Acquire a token, waiting if necessary."""
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self.last_update
            self.tokens = min(self.burst, self.tokens + elapsed * self.rate)
            self.last_update = now

            if self.tokens < 1:
                wait_time = (1 - self.tokens) / self.rate
                logger.debug(f"Rate limited, waiting {wait_time:.2f}s")
                await asyncio.sleep(wait_time)
                self.tokens = 0
            else:
                self.tokens -= 1

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass


class CircuitBreaker:
    """
    Circuit breaker for handling failing services.
    
    States:
    - CLOSED: Normal operation, requests pass through
    - OPEN: Service is failing, requests are rejected
    - HALF_OPEN: Testing if service has recovered
    
    Usage:
        breaker = CircuitBreaker(failure_threshold=5)
        
        @breaker
        async def call_external_service():
            ...
    """

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_requests: int = 3,
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_requests = half_open_requests
        
        self.failures = 0
        self.successes = 0
        self.state = "CLOSED"
        self.last_failure_time: Optional[float] = None
        self._lock = asyncio.Lock()

    async def _check_state(self) -> bool:
        """Check and update circuit state. Returns True if request should proceed."""
        async with self._lock:
            if self.state == "CLOSED":
                return True
            
            if self.state == "OPEN":
                if time.monotonic() - self.last_failure_time >= self.recovery_timeout:
                    self.state = "HALF_OPEN"
                    self.successes = 0
                    logger.info("Circuit breaker entering HALF_OPEN state")
                    return True
                return False
            
            if self.state == "HALF_OPEN":
                return True
            
            return False

    async def _record_success(self) -> None:
        """Record a successful request."""
        async with self._lock:
            if self.state == "HALF_OPEN":
                self.successes += 1
                if self.successes >= self.half_open_requests:
                    self.state = "CLOSED"
                    self.failures = 0
                    logger.info("Circuit breaker CLOSED")
            else:
                self.failures = 0

    async def _record_failure(self) -> None:
        """Record a failed request."""
        async with self._lock:
            self.failures += 1
            self.last_failure_time = time.monotonic()
            
            if self.state == "HALF_OPEN":
                self.state = "OPEN"
                logger.warning("Circuit breaker OPEN (half-open test failed)")
            elif self.failures >= self.failure_threshold:
                self.state = "OPEN"
                logger.warning(f"Circuit breaker OPEN (failures: {self.failures})")

    def __call__(self, func: Callable) -> Callable:
        """Decorator to wrap function with circuit breaker."""
        @wraps(func)
        async def wrapper(*args, **kwargs):
            if not await self._check_state():
                raise CircuitBreakerOpen(
                    f"Circuit breaker is OPEN for {func.__name__}"
                )
            
            try:
                result = await func(*args, **kwargs)
                await self._record_success()
                return result
            except Exception as e:
                await self._record_failure()
                raise
        
        return wrapper


class CircuitBreakerOpen(Exception):
    """Raised when circuit breaker is open."""
    pass


def retry_async(
    retries: int = 3,
    delay: float = 1.0,
    backoff: float = 2.0,
    exceptions: tuple = (Exception,),
):
    """
    Async retry decorator with exponential backoff.
    
    Usage:
        @retry_async(retries=3, delay=1.0)
        async def flaky_api_call():
            ...
    """
    def decorator(func: Callable):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            last_exception = None
            current_delay = delay
            
            for attempt in range(retries + 1):
                try:
                    return await func(*args, **kwargs)
                except exceptions as e:
                    last_exception = e
                    if attempt < retries:
                        logger.warning(
                            f"Retry {attempt + 1}/{retries} for {func.__name__} "
                            f"after {current_delay}s: {e}"
                        )
                        await asyncio.sleep(current_delay)
                        current_delay *= backoff
            
            raise last_exception
        
        return wrapper
    return decorator


def generate_signature(payload: bytes, secret: str, algorithm: str = "sha256") -> str:
    """Generate HMAC signature for webhook verification."""
    return hmac.new(
        secret.encode(),
        payload,
        getattr(hashlib, algorithm),
    ).hexdigest()


def verify_signature(
    payload: bytes,
    signature: str,
    secret: str,
    algorithm: str = "sha256",
) -> bool:
    """Verify HMAC signature."""
    expected = generate_signature(payload, secret, algorithm)
    return hmac.compare_digest(expected, signature)


async def batch_process(
    items: list[T],
    processor: Callable[[T], Any],
    batch_size: int = 10,
    delay_between_batches: float = 0.0,
) -> list[Any]:
    """
    Process items in batches with optional delay.
    
    Usage:
        results = await batch_process(
            items=emails,
            processor=send_email,
            batch_size=10,
            delay_between_batches=1.0,
        )
    """
    results = []
    
    for i in range(0, len(items), batch_size):
        batch = items[i:i + batch_size]
        batch_results = await asyncio.gather(
            *[processor(item) for item in batch],
            return_exceptions=True,
        )
        results.extend(batch_results)
        
        if i + batch_size < len(items) and delay_between_batches > 0:
            await asyncio.sleep(delay_between_batches)
    
    return results
