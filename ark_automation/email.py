"""
Email Automation - Send emails and manage sequences.
"""

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional
from string import Template

import httpx

logger = logging.getLogger(__name__)


@dataclass
class EmailMessage:
    """Email message data."""
    to: str
    subject: str
    html: Optional[str] = None
    text: Optional[str] = None
    from_email: Optional[str] = None
    from_name: Optional[str] = None
    reply_to: Optional[str] = None
    tags: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class EmailTemplate:
    """Email template with variable substitution."""
    name: str
    subject: str
    html: str
    text: Optional[str] = None

    def render(self, variables: dict[str, Any]) -> tuple[str, str, Optional[str]]:
        """Render template with variables."""
        subject = Template(self.subject).safe_substitute(variables)
        html = Template(self.html).safe_substitute(variables)
        text = Template(self.text).safe_substitute(variables) if self.text else None
        return subject, html, text


class EmailClient:
    """
    Email client supporting multiple providers.
    
    Usage:
        client = EmailClient(
            provider="resend",
            api_key="re_...",
            from_email="hello@company.com",
        )
        await client.send(
            to="user@example.com",
            subject="Welcome!",
            html="<h1>Hello!</h1>",
        )
    """

    PROVIDERS = {
        "resend": "https://api.resend.com/emails",
        "sendgrid": "https://api.sendgrid.com/v3/mail/send",
    }

    def __init__(
        self,
        provider: str,
        api_key: str,
        from_email: str,
        from_name: Optional[str] = None,
    ):
        if provider not in self.PROVIDERS:
            raise ValueError(f"Unsupported provider: {provider}")
        
        self.provider = provider
        self.api_key = api_key
        self.from_email = from_email
        self.from_name = from_name
        self.base_url = self.PROVIDERS[provider]

    async def send(
        self,
        to: str,
        subject: str,
        html: Optional[str] = None,
        text: Optional[str] = None,
        reply_to: Optional[str] = None,
        tags: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        """Send an email."""
        if self.provider == "resend":
            return await self._send_resend(to, subject, html, text, reply_to, tags)
        elif self.provider == "sendgrid":
            return await self._send_sendgrid(to, subject, html, text, reply_to, tags)

    async def _send_resend(
        self,
        to: str,
        subject: str,
        html: Optional[str],
        text: Optional[str],
        reply_to: Optional[str],
        tags: Optional[list[str]],
    ) -> dict[str, Any]:
        """Send via Resend API."""
        payload = {
            "from": f"{self.from_name} <{self.from_email}>" if self.from_name else self.from_email,
            "to": [to] if isinstance(to, str) else to,
            "subject": subject,
        }

        if html:
            payload["html"] = html
        if text:
            payload["text"] = text
        if reply_to:
            payload["reply_to"] = reply_to
        if tags:
            payload["tags"] = [{"name": t} for t in tags]

        async with httpx.AsyncClient() as client:
            response = await client.post(
                self.base_url,
                json=payload,
                headers={"Authorization": f"Bearer {self.api_key}"},
                timeout=30.0,
            )
            response.raise_for_status()
            return response.json()

    async def _send_sendgrid(
        self,
        to: str,
        subject: str,
        html: Optional[str],
        text: Optional[str],
        reply_to: Optional[str],
        tags: Optional[list[str]],
    ) -> dict[str, Any]:
        """Send via SendGrid API."""
        payload = {
            "personalizations": [{"to": [{"email": to}]}],
            "from": {"email": self.from_email, "name": self.from_name},
            "subject": subject,
            "content": [],
        }

        if text:
            payload["content"].append({"type": "text/plain", "value": text})
        if html:
            payload["content"].append({"type": "text/html", "value": html})
        if reply_to:
            payload["reply_to"] = {"email": reply_to}
        if tags:
            payload["categories"] = tags

        async with httpx.AsyncClient() as client:
            response = await client.post(
                self.base_url,
                json=payload,
                headers={"Authorization": f"Bearer {self.api_key}"},
                timeout=30.0,
            )
            response.raise_for_status()
            return {"status": "sent"}

    async def send_template(
        self,
        to: str,
        template: EmailTemplate,
        variables: dict[str, Any],
        **kwargs,
    ) -> dict[str, Any]:
        """Send an email using a template."""
        subject, html, text = template.render(variables)
        return await self.send(to=to, subject=subject, html=html, text=text, **kwargs)


@dataclass
class SequenceStep:
    """A step in an email sequence."""
    delay: timedelta
    template: EmailTemplate
    condition: Optional[str] = None  # e.g., "not_opened", "not_clicked"


class EmailSequence:
    """
    Automated email sequence with delays.
    
    Usage:
        sequence = EmailSequence(
            name="onboarding",
            client=email_client,
        )
        sequence.add_step(timedelta(days=0), welcome_template)
        sequence.add_step(timedelta(days=2), tips_template)
        
        await sequence.enroll("user@example.com", {"name": "John"})
    """

    def __init__(
        self,
        name: str,
        client: EmailClient,
        store: Optional[Any] = None,  # For persistence
    ):
        self.name = name
        self.client = client
        self.store = store
        self.steps: list[SequenceStep] = []

    def add_step(
        self,
        delay: timedelta,
        template: EmailTemplate,
        condition: Optional[str] = None,
    ) -> "EmailSequence":
        """Add a step to the sequence."""
        self.steps.append(SequenceStep(
            delay=delay,
            template=template,
            condition=condition,
        ))
        return self

    async def enroll(
        self,
        email: str,
        variables: dict[str, Any],
        start_from: int = 0,
    ) -> None:
        """Enroll a user in the sequence."""
        logger.info(f"Enrolling {email} in sequence {self.name}")

        for i, step in enumerate(self.steps[start_from:], start=start_from):
            # Wait for delay
            if step.delay.total_seconds() > 0:
                logger.info(f"Waiting {step.delay} before step {i + 1}")
                await asyncio.sleep(step.delay.total_seconds())

            # Check condition (simplified - real implementation would check tracking)
            if step.condition:
                logger.info(f"Checking condition: {step.condition}")
                # In a real implementation, check email opens/clicks

            # Send email
            try:
                result = await self.client.send_template(
                    to=email,
                    template=step.template,
                    variables=variables,
                    tags=[f"sequence:{self.name}", f"step:{i + 1}"],
                )
                logger.info(f"Sent step {i + 1} to {email}: {result}")
            except Exception as e:
                logger.error(f"Failed to send step {i + 1} to {email}: {e}")
                raise

    @classmethod
    def from_config(
        cls,
        config: dict[str, Any],
        client: EmailClient,
        templates: dict[str, EmailTemplate],
    ) -> "EmailSequence":
        """Create sequence from configuration dict."""
        sequence = cls(name=config["name"], client=client)
        
        for step_config in config["steps"]:
            delay_str = step_config.get("delay", "0")
            delay = cls._parse_delay(delay_str)
            
            template_name = step_config["template"]
            if template_name not in templates:
                raise ValueError(f"Template not found: {template_name}")
            
            sequence.add_step(
                delay=delay,
                template=templates[template_name],
                condition=step_config.get("condition"),
            )
        
        return sequence

    @staticmethod
    def _parse_delay(delay_str: str) -> timedelta:
        """Parse delay string like '2d', '1h', '30m'."""
        if isinstance(delay_str, (int, float)):
            return timedelta(seconds=delay_str)
        
        delay_str = str(delay_str).strip().lower()
        
        if delay_str.endswith("d"):
            return timedelta(days=int(delay_str[:-1]))
        elif delay_str.endswith("h"):
            return timedelta(hours=int(delay_str[:-1]))
        elif delay_str.endswith("m"):
            return timedelta(minutes=int(delay_str[:-1]))
        elif delay_str.endswith("s"):
            return timedelta(seconds=int(delay_str[:-1]))
        else:
            return timedelta(seconds=int(delay_str))
