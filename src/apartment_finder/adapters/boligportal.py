"""Boligportal adapter for Copenhagen apartment listings."""

import hashlib
import logging
import re
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

import requests
from bs4 import BeautifulSoup

from ..models.apartment import Amenities, Apartment
from ..utils.retry import retry_with_backoff
from . import register_adapter
from .base import BaseAdapter, SearchCriteria

logger = logging.getLogger(__name__)

# DKK to USD conversion rate (approximate)
DKK_TO_USD = 0.14


@register_adapter("boligportal")
class BoligportalAdapter(BaseAdapter):
    """
    Adapter for Boligportal.dk Danish apartment listings.

    Boligportal is one of the largest rental platforms in Denmark.
    """

    def __init__(self, config: Dict[str, Any], city_config: Dict[str, Any]):
        super().__init__(config, city_config)
        self.city = city_config.get("boligportal", {}).get("city", "copenhagen")
        self.areas = city_config.get("boligportal", {}).get("areas", [])
        self.rate_limit = config.get("rate_limit", 2)
        self.city_name = city_config.get("display_name", "Copenhagen")

    @retry_with_backoff(max_retries=3, backoff_factor=2)
    def fetch_listings(self, criteria: SearchCriteria) -> List[Apartment]:
        """Fetch apartment listings from Boligportal."""
        apartments = []

        try:
            logger.info(f"Fetching Boligportal listings for {self.city}")

            listings = self._scrape_listings(criteria)
            apartments.extend(listings)

        except Exception as e:
            logger.error(f"Error fetching from Boligportal: {e}")

        logger.info(f"Fetched {len(apartments)} listings from Boligportal")
        return apartments

    def _scrape_listings(self, criteria: SearchCriteria) -> List[Apartment]:
        """Scrape listings from Boligportal search page."""
        base_url = "https://www.boligportal.dk"

        # Convert USD criteria to DKK
        min_price_dkk = int(criteria.min_price_local)
        max_price_dkk = int(criteria.max_price_local)

        # Boligportal search URL for Copenhagen apartments
        search_url = f"{base_url}/lejeboliger/koebenhavn"

        params = {
            "minRent": min_price_dkk,
            "maxRent": max_price_dkk,
            "minRooms": criteria.min_bedrooms,
            "maxRooms": criteria.max_bedrooms,
        }

        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9,da;q=0.8",
        }

        try:
            response = requests.get(search_url, params=params, headers=headers, timeout=30)
            response.raise_for_status()
        except requests.RequestException as e:
            logger.error(f"Failed to fetch Boligportal listings: {e}")
            return []

        soup = BeautifulSoup(response.text, "html.parser")
        apartments = []

        # Find listing cards - Boligportal uses various structures
        listings = soup.select("article.listing, div.listing-card, div[data-listing-id]")

        if not listings:
            # Try alternative selectors
            listings = soup.select(".search-result, .rental-listing")

        logger.debug(f"Found {len(listings)} raw listings on page")

        for listing in listings[:50]:
            apartment = self._parse_listing(listing, base_url)
            if apartment:
                apartments.append(apartment)

        return apartments

    def _parse_listing(self, listing, base_url: str) -> Optional[Apartment]:
        """Parse a single listing element."""
        try:
            # Extract URL and title
            link = listing.select_one("a[href*='/lejebolig/']")
            if not link:
                return None

            href = link.get("href", "")
            title = link.get_text(strip=True) or listing.select_one("h2, h3, .title")
            if isinstance(title, str):
                pass
            elif title:
                title = title.get_text(strip=True)
            else:
                title = "Copenhagen Apartment"

            if not href:
                return None

            # Make URL absolute
            if href.startswith("/"):
                url = base_url + href
            else:
                url = href

            # Extract price (in DKK)
            price_dkk = 0.0
            price_elem = listing.select_one(".price, .rent, [data-price]")
            if price_elem:
                price_text = price_elem.get_text(strip=True)
                price_match = re.search(r"([\d.,]+)", price_text.replace(".", "").replace(",", ""))
                if price_match:
                    price_dkk = float(price_match.group(1))

            # Convert to USD
            price_usd = price_dkk * DKK_TO_USD

            # Extract rooms (bedrooms)
            bedrooms = None
            rooms_elem = listing.select_one(".rooms, [data-rooms]")
            if rooms_elem:
                rooms_match = re.search(r"(\d+)", rooms_elem.get_text())
                if rooms_match:
                    bedrooms = int(rooms_match.group(1))

            # Extract size (sqm -> sqft)
            sqft = None
            size_elem = listing.select_one(".size, .area, [data-size]")
            if size_elem:
                size_match = re.search(r"(\d+)", size_elem.get_text())
                if size_match:
                    sqm = int(size_match.group(1))
                    sqft = int(sqm * 10.764)  # Convert sqm to sqft

            # Extract neighborhood
            neighborhood = None
            location_elem = listing.select_one(".location, .address, .area-name")
            if location_elem:
                neighborhood = location_elem.get_text(strip=True)

            # Extract thumbnail
            thumbnail_url = None
            img_elem = listing.select_one("img")
            if img_elem:
                thumbnail_url = img_elem.get("src") or img_elem.get("data-src")

            # Generate unique ID
            id_match = re.search(r"/(\d+)/?", url)
            listing_id = id_match.group(1) if id_match else hashlib.sha256(url.encode()).hexdigest()[:16]

            return Apartment(
                source_id=f"boligportal_{listing_id}",
                source_name="boligportal",
                title=title,
                url=url,
                price_local=price_dkk,
                currency="DKK",
                price_usd=price_usd,
                bedrooms=bedrooms,
                bathrooms=None,
                sqft=sqft,
                address=None,
                neighborhood=neighborhood,
                city=self.city_name,
                country="Denmark",
                latitude=55.6761,  # Copenhagen center
                longitude=12.5683,
                amenities=Amenities(),
                description=None,
                images=[],
                thumbnail_url=thumbnail_url,
                posted_date=None,
                fetched_at=datetime.utcnow(),
            )
        except Exception as e:
            logger.debug(f"Failed to parse listing: {e}")
            return None

    def _normalize(self, raw: Dict[str, Any]) -> Optional[Apartment]:
        """Not used in direct scraping approach."""
        return None
