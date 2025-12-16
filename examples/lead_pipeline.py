#!/usr/bin/env python3
"""
Example: Lead Enrichment Pipeline

Run with: python examples/lead_pipeline.py --email "test@example.com"
"""

import argparse
import asyncio
import json
import os
import sys
from dotenv import load_dotenv

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ark_automation import LeadEnricher, Lead


async def main(emails: list[str], output_format: str = "json"):
    """Run lead enrichment pipeline."""
    load_dotenv()
    
    # Initialize enricher with available API keys
    enricher = LeadEnricher(
        hunter_api_key=os.getenv("HUNTER_API_KEY"),
        clearbit_api_key=os.getenv("CLEARBIT_API_KEY"),
    )
    
    print(f"Enriching {len(emails)} lead(s)...\n")
    
    # Process leads
    if len(emails) == 1:
        leads = [await enricher.enrich(emails[0])]
    else:
        leads = await enricher.enrich_batch(emails, concurrency=3)
    
    # Output results
    for lead in leads:
        if output_format == "json":
            print(json.dumps({
                "email": lead.email,
                "name": lead.full_name or f"{lead.first_name or ''} {lead.last_name or ''}".strip(),
                "company": lead.company_name,
                "title": lead.title,
                "linkedin": lead.linkedin_url,
                "phone": lead.phone,
                "location": lead.location,
                "industry": lead.industry,
                "company_size": lead.company_size,
                "confidence": lead.confidence_score,
                "sources": lead.sources,
            }, indent=2))
        else:
            print(f"{'='*50}")
            print(f"Email:      {lead.email}")
            print(f"Name:       {lead.full_name or f'{lead.first_name or ''} {lead.last_name or ''}'.strip() or 'N/A'}")
            print(f"Company:    {lead.company_name or 'N/A'}")
            print(f"Title:      {lead.title or 'N/A'}")
            print(f"LinkedIn:   {lead.linkedin_url or 'N/A'}")
            print(f"Phone:      {lead.phone or 'N/A'}")
            print(f"Location:   {lead.location or 'N/A'}")
            print(f"Industry:   {lead.industry or 'N/A'}")
            print(f"Size:       {lead.company_size or 'N/A'}")
            print(f"Confidence: {lead.confidence_score:.0%}")
            print(f"Sources:    {', '.join(lead.sources) or 'None'}")
    
    # Summary
    enriched_count = sum(1 for l in leads if l.is_enriched)
    print(f"\n{'='*50}")
    print(f"Summary: {enriched_count}/{len(leads)} leads enriched")
    avg_confidence = sum(l.confidence_score for l in leads) / len(leads)
    print(f"Average confidence: {avg_confidence:.0%}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Enrich lead data")
    parser.add_argument(
        "--email", "-e",
        action="append",
        required=True,
        help="Email address to enrich (can specify multiple)",
    )
    parser.add_argument(
        "--format", "-f",
        choices=["json", "text"],
        default="text",
        help="Output format",
    )
    
    args = parser.parse_args()
    asyncio.run(main(args.email, args.format))
