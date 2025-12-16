"""
Lead Enrichment - Enrich contact data from multiple sources.
"""

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

import httpx

logger = logging.getLogger(__name__)


@dataclass
class Lead:
    """Enriched lead data."""
    email: str
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    full_name: Optional[str] = None
    company_name: Optional[str] = None
    company_domain: Optional[str] = None
    role: Optional[str] = None
    title: Optional[str] = None
    linkedin_url: Optional[str] = None
    twitter_handle: Optional[str] = None
    phone: Optional[str] = None
    location: Optional[str] = None
    company_size: Optional[str] = None
    industry: Optional[str] = None
    confidence_score: float = 0.0
    sources: list[str] = field(default_factory=list)
    enriched_at: datetime = field(default_factory=datetime.utcnow)
    raw_data: dict[str, Any] = field(default_factory=dict)

    @property
    def is_enriched(self) -> bool:
        return bool(self.company_name or self.full_name)


class HunterClient:
    """Hunter.io API client for email verification and enrichment."""

    BASE_URL = "https://api.hunter.io/v2"

    def __init__(self, api_key: str):
        self.api_key = api_key

    async def verify_email(self, email: str) -> dict[str, Any]:
        """Verify if an email address is valid."""
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{self.BASE_URL}/email-verifier",
                params={"email": email, "api_key": self.api_key},
                timeout=30.0,
            )
            response.raise_for_status()
            return response.json()["data"]

    async def find_email(self, domain: str, first_name: str, last_name: str) -> dict[str, Any]:
        """Find email address for a person at a company."""
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{self.BASE_URL}/email-finder",
                params={
                    "domain": domain,
                    "first_name": first_name,
                    "last_name": last_name,
                    "api_key": self.api_key,
                },
                timeout=30.0,
            )
            response.raise_for_status()
            return response.json()["data"]

    async def domain_search(self, domain: str, limit: int = 10) -> list[dict[str, Any]]:
        """Find all email addresses for a domain."""
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{self.BASE_URL}/domain-search",
                params={
                    "domain": domain,
                    "limit": limit,
                    "api_key": self.api_key,
                },
                timeout=30.0,
            )
            response.raise_for_status()
            return response.json()["data"]["emails"]

    async def enrich(self, email: str) -> Optional[dict[str, Any]]:
        """Get enrichment data for an email."""
        try:
            verification = await self.verify_email(email)
            return {
                "first_name": verification.get("first_name"),
                "last_name": verification.get("last_name"),
                "position": verification.get("position"),
                "company": verification.get("company"),
                "linkedin": verification.get("linkedin"),
                "twitter": verification.get("twitter"),
                "phone": verification.get("phone_number"),
                "score": verification.get("score", 0),
            }
        except Exception as e:
            logger.warning(f"Hunter enrichment failed for {email}: {e}")
            return None


class ClearbitClient:
    """Clearbit API client for company and person enrichment."""

    PERSON_URL = "https://person.clearbit.com/v2/people/find"
    COMPANY_URL = "https://company.clearbit.com/v2/companies/find"

    def __init__(self, api_key: str):
        self.api_key = api_key

    async def enrich_person(self, email: str) -> Optional[dict[str, Any]]:
        """Enrich person data from email."""
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    self.PERSON_URL,
                    params={"email": email},
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    timeout=30.0,
                )
                if response.status_code == 404:
                    return None
                response.raise_for_status()
                return response.json()
        except Exception as e:
            logger.warning(f"Clearbit person enrichment failed for {email}: {e}")
            return None

    async def enrich_company(self, domain: str) -> Optional[dict[str, Any]]:
        """Enrich company data from domain."""
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    self.COMPANY_URL,
                    params={"domain": domain},
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    timeout=30.0,
                )
                if response.status_code == 404:
                    return None
                response.raise_for_status()
                return response.json()
        except Exception as e:
            logger.warning(f"Clearbit company enrichment failed for {domain}: {e}")
            return None


class LeadEnricher:
    """
    Multi-source lead enrichment pipeline.
    
    Usage:
        enricher = LeadEnricher(
            hunter_api_key="...",
            clearbit_api_key="...",
        )
        lead = await enricher.enrich("john@company.com")
    """

    def __init__(
        self,
        hunter_api_key: Optional[str] = None,
        clearbit_api_key: Optional[str] = None,
    ):
        self.hunter = HunterClient(hunter_api_key) if hunter_api_key else None
        self.clearbit = ClearbitClient(clearbit_api_key) if clearbit_api_key else None

    async def enrich(self, email: str) -> Lead:
        """Enrich a lead from all available sources."""
        lead = Lead(email=email)
        
        # Extract domain from email
        domain = email.split("@")[1] if "@" in email else None

        # Gather enrichment from all sources concurrently
        tasks = []
        
        if self.hunter:
            tasks.append(self._enrich_from_hunter(lead))
        
        if self.clearbit:
            tasks.append(self._enrich_from_clearbit(lead))

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        # Calculate confidence score
        lead.confidence_score = self._calculate_confidence(lead)
        
        return lead

    async def _enrich_from_hunter(self, lead: Lead) -> None:
        """Enrich lead from Hunter.io."""
        data = await self.hunter.enrich(lead.email)
        if not data:
            return

        lead.sources.append("hunter")
        lead.raw_data["hunter"] = data

        # Merge data (don't overwrite existing)
        if data.get("first_name") and not lead.first_name:
            lead.first_name = data["first_name"]
        if data.get("last_name") and not lead.last_name:
            lead.last_name = data["last_name"]
        if data.get("position") and not lead.title:
            lead.title = data["position"]
        if data.get("company") and not lead.company_name:
            lead.company_name = data["company"]
        if data.get("linkedin") and not lead.linkedin_url:
            lead.linkedin_url = data["linkedin"]
        if data.get("twitter") and not lead.twitter_handle:
            lead.twitter_handle = data["twitter"]
        if data.get("phone") and not lead.phone:
            lead.phone = data["phone"]

    async def _enrich_from_clearbit(self, lead: Lead) -> None:
        """Enrich lead from Clearbit."""
        data = await self.clearbit.enrich_person(lead.email)
        if not data:
            return

        lead.sources.append("clearbit")
        lead.raw_data["clearbit"] = data

        # Person data
        person = data.get("person", data)
        if person.get("name"):
            name = person["name"]
            if name.get("givenName") and not lead.first_name:
                lead.first_name = name["givenName"]
            if name.get("familyName") and not lead.last_name:
                lead.last_name = name["familyName"]
            if name.get("fullName") and not lead.full_name:
                lead.full_name = name["fullName"]

        if person.get("employment"):
            emp = person["employment"]
            if emp.get("title") and not lead.title:
                lead.title = emp["title"]
            if emp.get("role") and not lead.role:
                lead.role = emp["role"]
            if emp.get("name") and not lead.company_name:
                lead.company_name = emp["name"]

        if person.get("linkedin") and not lead.linkedin_url:
            lead.linkedin_url = person["linkedin"]["handle"]
        if person.get("twitter") and not lead.twitter_handle:
            lead.twitter_handle = person["twitter"]["handle"]
        if person.get("location") and not lead.location:
            lead.location = person["location"]

        # Company data
        company = data.get("company")
        if company:
            if company.get("name") and not lead.company_name:
                lead.company_name = company["name"]
            if company.get("domain") and not lead.company_domain:
                lead.company_domain = company["domain"]
            if company.get("category", {}).get("industry") and not lead.industry:
                lead.industry = company["category"]["industry"]
            if company.get("metrics", {}).get("employeesRange") and not lead.company_size:
                lead.company_size = company["metrics"]["employeesRange"]

    def _calculate_confidence(self, lead: Lead) -> float:
        """Calculate confidence score based on data completeness."""
        score = 0.0
        weights = {
            "email": 0.1,
            "full_name": 0.15,
            "company_name": 0.15,
            "title": 0.1,
            "linkedin_url": 0.1,
            "phone": 0.1,
            "company_domain": 0.1,
            "industry": 0.1,
            "location": 0.05,
            "twitter_handle": 0.05,
        }

        for field, weight in weights.items():
            if getattr(lead, field, None):
                score += weight

        # Bonus for multiple sources
        if len(lead.sources) > 1:
            score = min(1.0, score * 1.1)

        return round(score, 2)

    async def enrich_batch(
        self,
        emails: list[str],
        concurrency: int = 5,
    ) -> list[Lead]:
        """Enrich multiple leads with rate limiting."""
        semaphore = asyncio.Semaphore(concurrency)

        async def enrich_with_limit(email: str) -> Lead:
            async with semaphore:
                return await self.enrich(email)

        tasks = [enrich_with_limit(email) for email in emails]
        return await asyncio.gather(*tasks)
