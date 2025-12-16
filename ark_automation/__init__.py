"""
ARK Automation - Python patterns for workflow automation.
"""

from ark_automation.webhooks import N8NWebhookHandler, WebhookEvent
from ark_automation.enrichment import LeadEnricher, Lead
from ark_automation.email import EmailClient, EmailSequence
from ark_automation.queue import TaskQueue, task

__version__ = "0.1.0"
__all__ = [
    "N8NWebhookHandler",
    "WebhookEvent",
    "LeadEnricher",
    "Lead",
    "EmailClient",
    "EmailSequence",
    "TaskQueue",
    "task",
]
