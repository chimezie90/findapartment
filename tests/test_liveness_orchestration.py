"""ApartmentFinder._check_liveness and the get_listings `active` flag (need DATABASE_URL)."""

import os
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from apartment_finder.db import get_connection, init_db
from apartment_finder.main import ApartmentFinder
from apartment_finder.models.apartment import Amenities, Apartment
from apartment_finder.services.deduplication import DeduplicationService


@pytest.fixture(autouse=True)
def clean_db():
    if not os.environ.get("DATABASE_URL"):
        pytest.skip("DATABASE_URL not set — cannot run PostgreSQL tests")
    init_db()
    with get_connection() as conn:
        conn.cursor().execute("DELETE FROM ratings; DELETE FROM comments; DELETE FROM seen_listings")
    yield
    with get_connection() as conn:
        conn.cursor().execute("DELETE FROM ratings; DELETE FROM comments; DELETE FROM seen_listings")


def _apt(source_id, source_name="balder"):
    return Apartment(
        source_id=source_id, source_name=source_name, title=source_id,
        url=f"https://example.com/{source_id}", price_local=1000.0, currency="DKK",
        price_usd=140.0, bedrooms=2, bathrooms=None, sqft=None,
        city="Copenhagen", country="Denmark", amenities=Amenities(),
    )


def _set(source_id, **cols):
    sets = ", ".join(f"{k} = %s" for k in cols)
    with get_connection() as conn:
        conn.cursor().execute(
            f"UPDATE seen_listings SET {sets} WHERE source_id = %s", (*cols.values(), source_id)
        )


def _status(source_id):
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT status, status_checked_at FROM seen_listings WHERE source_id = %s", (source_id,))
        return cur.fetchone()


def _finder():
    finder = ApartmentFinder.__new__(ApartmentFinder)
    finder.config = {"sources": {}}
    finder.dedup_service = DeduplicationService()
    return finder


def test_check_liveness_applies_statuses_and_isolates_failing_sources():
    DeduplicationService().filter_new_listings(
        [_apt("b_gone"), _apt("b_live"), _apt("b_unchecked"), _apt("l_1", "lejebolig")]
    )
    city_config = {"display_name": "Copenhagen", "sources": ["lejebolig", "balder", "nope"]}

    balder = MagicMock()
    balder.check_status.return_value = {
        "https://example.com/b_gone": "gone",
        "https://example.com/b_live": "active",
    }
    broken = MagicMock()
    broken.check_status.side_effect = RuntimeError("boom")

    def fake_get_adapter(name, *_):
        return {"balder": balder, "lejebolig": broken}[name]

    with patch("apartment_finder.main.get_adapter", side_effect=fake_get_adapter):
        _finder()._check_liveness(city_config, None, datetime.utcnow() + timedelta(seconds=1))

    assert _status("b_gone")["status"] == "gone"
    assert _status("b_live")["status"] == "active"
    assert _status("b_live")["status_checked_at"] is not None
    # Omitted from the result = not checked: stays first in line for next run
    assert _status("b_unchecked")["status_checked_at"] is None
    assert _status("l_1")["status_checked_at"] is None


def test_check_liveness_respects_only_source():
    DeduplicationService().filter_new_listings([_apt("b_1")])
    with patch("apartment_finder.main.get_adapter") as get_adapter:
        _finder()._check_liveness(
            {"display_name": "Copenhagen", "sources": ["balder"]}, "lejebolig",
            datetime.utcnow() + timedelta(seconds=1),
        )
    get_adapter.assert_not_called()


def test_get_listings_active_flag_is_relative_to_source():
    from apartment_finder.web.app import get_listings

    DeduplicationService().filter_new_listings(
        [_apt("fresh"), _apt("stale"), _apt("gone"),
         _apt("dead_src_old", "deadsrc"), _apt("dead_src_older", "deadsrc")]
    )
    now = datetime.utcnow()
    _set("stale", last_seen_at=now - timedelta(days=4))
    _set("gone", status="gone")
    # A source whose scraper stopped weeks ago: its newest rows stay active
    _set("dead_src_old", last_seen_at=now - timedelta(days=20))
    _set("dead_src_older", last_seen_at=now - timedelta(days=25))

    active = {row["source_id"]: row["active"] for row in get_listings()}
    assert active == {
        "fresh": True, "stale": False, "gone": False,
        "dead_src_old": True, "dead_src_older": False,
    }


def test_feed_uses_full_text_but_returns_compact_active_cards():
    from apartment_finder.web.app import app

    DeduplicationService().filter_new_listings([_apt("fresh"), _apt("gone")])
    _set("gone", status="gone")
    _set("fresh", description="a" * 250 + " private balcony", neighborhood="Østerbro")
    client = app.test_client()
    cards = client.get("/api/feed?prefer=balcony&require=Østerbro").get_json()
    assert len(cards) == 1
    assert cards[0]["matches"] == ["balcony"]
    assert len(cards[0]["description"]) == 150
    assert cards[0]["match"]["score"] >= 0
    assert len(client.get("/api/feed").get_json()) == 1
    assert len(client.get("/api/feed?inactive=1").get_json()) == 2
    assert client.get("/api/feed?avoid=balcony").get_json() == []


def test_feed_recognizes_danish_amenities_and_flags_old_sources():
    from apartment_finder.web.app import app

    DeduplicationService().filter_new_listings([_apt("with"), _apt("without")])
    old = datetime.utcnow() - timedelta(days=14)
    _set("with", description="Med altan og opvaskemaskine", last_seen_at=old)
    _set("without", description="Uden altan", last_seen_at=old)
    cards = app.test_client().get("/api/feed?require=balcony&prefer=dishwasher").get_json()
    assert [card["source_id"] for card in cards] == ["with"]
    assert cards[0]["matches"] == ["dishwasher"]
    assert cards[0]["stale"] is True


def test_catalog_widens_copenhagen_only_for_non_email_runs():
    from apartment_finder.config import load_config

    finder = ApartmentFinder.__new__(ApartmentFinder)
    finder.config = load_config()
    finder.currency_service = MagicMock()
    finder.currency_service.convert_from_usd.side_effect = lambda value, currency: value * 7
    finder.dedup_service = MagicMock()
    finder.scoring_service = MagicMock()
    city = finder.config["cities"]["copenhagen"]
    with patch("apartment_finder.main.get_adapter") as factory:
        adapter = factory.return_value
        adapter.fetch_listings.return_value = []
        finder._process_city("copenhagen", city, "boligportal", catalog=True)
        catalog = adapter.fetch_listings.call_args.args[0]
        finder._process_city("copenhagen", city, "boligportal")
        digest = adapter.fetch_listings.call_args.args[0]
    assert catalog.min_price_local < digest.min_price_local
    assert catalog.max_bedrooms > digest.max_bedrooms
    assert catalog.max_price_local == digest.max_price_local
