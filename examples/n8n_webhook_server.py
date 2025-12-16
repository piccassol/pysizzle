#!/usr/bin/env python3
"""
Example: n8n Webhook Server

Run with: uvicorn examples.n8n_webhook_server:app --reload
"""

import os
import logging
from dotenv import load_dotenv

from ark_automation import N8NWebhookHandler, WebhookEvent, LeadEnricher

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize handler
handler = N8NWebhookHandler(
    secret=os.getenv("N8N_WEBHOOK_SECRET"),
    n8n_base_url=os.getenv("N8N_BASE_URL", "http://localhost:5678"),
)

# Initialize enricher (optional)
enricher = LeadEnricher(
    hunter_api_key=os.getenv("HUNTER_API_KEY"),
    clearbit_api_key=os.getenv("CLEARBIT_API_KEY"),
)


# Register event handlers
@handler.on("new_lead")
async def handle_new_lead(event: WebhookEvent):
    """Process new lead from n8n workflow."""
    logger.info(f"Received new lead: {event.payload}")
    
    email = event.payload.get("email")
    if not email:
        return {"status": "error", "message": "No email provided"}
    
    # Enrich the lead
    lead = await enricher.enrich(email)
    
    logger.info(f"Enriched lead: {lead.company_name} - {lead.title}")
    
    # Optionally trigger another n8n workflow
    if lead.is_enriched:
        await handler.trigger(
            workflow_id="lead-enriched",
            data={
                "email": lead.email,
                "company": lead.company_name,
                "title": lead.title,
                "linkedin": lead.linkedin_url,
                "confidence": lead.confidence_score,
            }
        )
    
    return {
        "status": "success",
        "enriched": lead.is_enriched,
        "company": lead.company_name,
    }


@handler.on("contact_form")
async def handle_contact_form(event: WebhookEvent):
    """Process contact form submissions."""
    logger.info(f"Contact form submission: {event.payload}")
    
    # Extract form data
    name = event.payload.get("name", "")
    email = event.payload.get("email", "")
    message = event.payload.get("message", "")
    
    # You could save to database, send notification, etc.
    
    return {
        "status": "received",
        "name": name,
        "email": email,
    }


@handler.on("*")
async def log_all_events(event: WebhookEvent):
    """Log all events (wildcard handler)."""
    logger.info(f"Event received: {event.event_type} - {event.id}")


# Middleware example
@handler.middleware
async def add_timestamp(event: WebhookEvent) -> WebhookEvent:
    """Add processing timestamp to all events."""
    event.payload["_processed_at"] = event.timestamp.isoformat()
    return event


# Create FastAPI app
app = handler.create_fastapi_router()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", 8000)))
