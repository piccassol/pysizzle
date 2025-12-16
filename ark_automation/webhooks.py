"""
n8n Webhook Handler - Receive and process workflow triggers.
"""

import hashlib
import hmac
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Coroutine, Optional
from functools import wraps

import httpx
from fastapi import FastAPI, Request, HTTPException, Header

logger = logging.getLogger(__name__)


@dataclass
class WebhookEvent:
    """Represents an incoming webhook event."""
    event_type: str
    payload: dict[str, Any]
    timestamp: datetime = field(default_factory=datetime.utcnow)
    source: str = "n8n"
    raw_body: Optional[bytes] = None

    @property
    def id(self) -> str:
        """Generate unique event ID."""
        content = f"{self.event_type}:{self.timestamp.isoformat()}:{json.dumps(self.payload)}"
        return hashlib.sha256(content.encode()).hexdigest()[:16]


class N8NWebhookHandler:
    """
    Handler for n8n webhooks with signature verification and event routing.
    
    Usage:
        handler = N8NWebhookHandler(secret="your-secret")
        
        @handler.on("new_lead")
        async def process_lead(event: WebhookEvent):
            print(f"New lead: {event.payload}")
    """

    def __init__(
        self,
        secret: Optional[str] = None,
        n8n_base_url: Optional[str] = None,
    ):
        self.secret = secret
        self.n8n_base_url = n8n_base_url or "http://localhost:5678"
        self._handlers: dict[str, list[Callable]] = {}
        self._middleware: list[Callable] = []

    def on(self, event_type: str):
        """Decorator to register an event handler."""
        def decorator(func: Callable[[WebhookEvent], Coroutine]):
            if event_type not in self._handlers:
                self._handlers[event_type] = []
            self._handlers[event_type].append(func)
            return func
        return decorator

    def middleware(self, func: Callable):
        """Add middleware to process all events."""
        self._middleware.append(func)
        return func

    def verify_signature(self, body: bytes, signature: str) -> bool:
        """Verify webhook signature using HMAC-SHA256."""
        if not self.secret:
            return True  # No verification if no secret configured
        
        expected = hmac.new(
            self.secret.encode(),
            body,
            hashlib.sha256
        ).hexdigest()
        
        return hmac.compare_digest(f"sha256={expected}", signature)

    async def handle(self, event: WebhookEvent) -> dict[str, Any]:
        """Process a webhook event through handlers."""
        # Run middleware
        for mw in self._middleware:
            event = await mw(event) if callable(mw) else event
            if event is None:
                return {"status": "filtered", "event_id": None}

        # Get handlers for this event type
        handlers = self._handlers.get(event.event_type, [])
        handlers.extend(self._handlers.get("*", []))  # Wildcard handlers

        if not handlers:
            logger.warning(f"No handlers for event type: {event.event_type}")
            return {"status": "no_handler", "event_id": event.id}

        # Run all handlers
        results = []
        for handler in handlers:
            try:
                result = await handler(event)
                results.append({"handler": handler.__name__, "result": result})
            except Exception as e:
                logger.error(f"Handler {handler.__name__} failed: {e}")
                results.append({"handler": handler.__name__, "error": str(e)})

        return {"status": "processed", "event_id": event.id, "results": results}

    async def trigger(
        self,
        workflow_id: str,
        data: dict[str, Any],
        webhook_path: Optional[str] = None,
    ) -> dict[str, Any]:
        """Trigger an n8n workflow via webhook."""
        url = webhook_path or f"{self.n8n_base_url}/webhook/{workflow_id}"
        
        async with httpx.AsyncClient() as client:
            response = await client.post(url, json=data, timeout=30.0)
            response.raise_for_status()
            return response.json()

    def create_fastapi_router(self) -> FastAPI:
        """Create a FastAPI app with webhook endpoint."""
        app = FastAPI(title="Webhook Handler")

        @app.post("/webhook/{event_type}")
        async def webhook_endpoint(
            event_type: str,
            request: Request,
            x_webhook_signature: Optional[str] = Header(None),
        ):
            body = await request.body()
            
            # Verify signature if configured
            if self.secret and x_webhook_signature:
                if not self.verify_signature(body, x_webhook_signature):
                    raise HTTPException(status_code=401, detail="Invalid signature")
            
            # Parse payload
            try:
                payload = json.loads(body)
            except json.JSONDecodeError:
                raise HTTPException(status_code=400, detail="Invalid JSON")
            
            # Create event
            event = WebhookEvent(
                event_type=event_type,
                payload=payload,
                raw_body=body,
            )
            
            # Process
            result = await self.handle(event)
            return result

        @app.get("/health")
        async def health():
            return {"status": "healthy", "handlers": list(self._handlers.keys())}

        return app


class WebhookRetry:
    """Retry decorator for webhook handlers with exponential backoff."""

    def __init__(
        self,
        max_retries: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
    ):
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay

    def __call__(self, func: Callable):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            import asyncio
            
            last_exception = None
            for attempt in range(self.max_retries + 1):
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    last_exception = e
                    if attempt < self.max_retries:
                        delay = min(
                            self.base_delay * (2 ** attempt),
                            self.max_delay
                        )
                        logger.warning(
                            f"Retry {attempt + 1}/{self.max_retries} "
                            f"for {func.__name__} after {delay}s: {e}"
                        )
                        await asyncio.sleep(delay)
            
            raise last_exception
        
        return wrapper
