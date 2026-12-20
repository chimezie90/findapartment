"""Simple web viewer for apartment listings."""

import gzip
from functools import lru_cache
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from flask import Flask, jsonify, send_from_directory, request
import requests as http_requests

from ..config import load_config
from ..db import get_connection, init_db
from ..homes import costs as home_costs
from ..services.currency import CurrencyService

app = Flask(__name__, static_folder='static')

# Empty fallback when no database exists
SAMPLE_LISTINGS = []


def load_seed_data(conn):
    """Load seed listings from JSON file if available."""
    seed_paths = [
        Path(__file__).parent.parent.parent.parent / "data" / "seed_listings.json",
        Path.cwd() / "data" / "seed_listings.json",
    ]

    for seed_path in seed_paths:
        if seed_path.exists():
            try:
                with open(seed_path, 'r') as f:
                    listings = json.load(f)

                cur = conn.cursor()
                for listing in listings:
                    cur.execute("""
                        INSERT INTO seen_listings
                        (source_id, source_name, city, title, price_usd, url,
                         first_seen_at, last_seen_at, sent_in_email)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (source_id) DO NOTHING
                    """, (
                        listing.get('source_id'),
                        listing.get('source_name'),
                        listing.get('city'),
                        listing.get('title'),
                        listing.get('price_usd'),
                        listing.get('url'),
                        listing.get('first_seen_at'),
                        listing.get('last_seen_at'),
                        bool(listing.get('sent_in_email', False))
                    ))

                conn.commit()
                print(f"Loaded {len(listings)} seed listings from {seed_path}")
                return
            except Exception as e:
                print(f"Error loading seed data: {e}")


def _init_app_db():
    """Load historical example listings only for explicit demo installations."""
    init_db()
    if os.environ.get('LOAD_SEED_DATA') != '1':
        return

    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) AS cnt FROM seen_listings")
        count = cur.fetchone()['cnt']
        if count == 0:
            load_seed_data(conn)


# A listing not re-seen within this many days of its source's latest sighting
# is shown as inactive, even if no liveness check has confirmed it gone.
# Relative to the source (not now) so a broken scraper or missed cron doesn't
# blank out every listing from that source.
ACTIVE_WINDOW_DAYS = 3


def get_listings(active_only=False):
    """Filter after computing each source’s last sighting."""
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(f"""
            SELECT * FROM (SELECT
                source_id,
                source_name,
                city,
                title,
                price_usd,
                url,
                first_seen_at,
                last_seen_at,
                sent_in_email,
                latitude,
                longitude,
                thumbnail_url,
                description,
                neighborhood,
                bedrooms,
                bathrooms,
                size_sqm,
                amenities,
                posted_date,
                status,
                (status = 'active'
                 AND last_seen_at > MAX(last_seen_at) OVER (PARTITION BY source_name)
                                    - make_interval(days => %s)) AS active
            FROM seen_listings) listings
            {"WHERE active" if active_only else ""}
            ORDER BY first_seen_at DESC, source_id
        """, (ACTIVE_WINDOW_DAYS,))
        rows = cur.fetchall()

    if not rows:
        return SAMPLE_LISTINGS
    return [dict(row) for row in rows]


def get_listing(source_id):
    """Fetch a single listing by ID."""
    # Check sample data first
    for listing in SAMPLE_LISTINGS:
        if listing['source_id'] == source_id:
            return listing

    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT * FROM seen_listings WHERE source_id = %s
            """, (source_id,))
            row = cur.fetchone()
        return dict(row) if row else None
    except Exception as e:
        print(f"Database error: {e}")
        return None


# Routes
@app.route('/')
def index():
    """Serve the main HTML page."""
    return send_from_directory('static', 'index.html')


@app.route('/listing')
def listing_page():
    """Serve the listing detail page."""
    return send_from_directory('static', 'listing.html')


@app.route('/api/listings')
def api_listings():
    """Return all listings as JSON."""
    listings = get_listings()
    return jsonify(listings)


def _terms():
    # Bound query work. Values are literal substrings, never SQL patterns.
    return {key: [v.strip().lower()[:60] for v in request.args.getlist(key)
                  if v.strip()][:6] for key in ('require', 'avoid', 'prefer')}


def _search_order(terms, columns, conditions, params, order):
    text = f"lower(concat_ws(' ', {columns}))"
    for key, op in (('require', '> 0'), ('avoid', '= 0')):
        for term in terms.get(key, []):
            conditions.append(f"strpos({text}, %s) {op}")
            params.append(term)
    preferred = terms.get('prefer', [])
    if preferred:
        params.extend(preferred)
        hits = ' + '.join([f"(strpos({text}, %s) > 0)::int"] * len(preferred))
        order = f"({hits}) DESC, {order}"
    return order


@lru_cache(maxsize=1)
def _preferred_areas():
    config = Path(__file__).resolve().parents[3] / 'config' / 'config.yaml'
    if not config.exists():
        return ()
    return tuple(load_config(str(config))['search'].get('preferred_neighborhoods', []))


def _listing_features(row, compact=False):
    body = ' '.join(row.get(k) or '' for k in ('amenities', 'description'))
    return extract_features(row.get('title'), body, compact)


_RENTAL_SYNONYMS = {
    'balcony': ('altan', 'balkon'),
    'dishwasher': ('opvaskemaskine', 'geschirrspüler'),
    'elevator': ('lift', 'aufzug'),
    'parking': ('parkering', 'stellplatz'),
    'pets allowed': ('pets ok', 'pet friendly', 'pet-friendly', 'husdyr tilladt'),
}


def _mentions(text, term):
    return any(word in text and not any(prefix + word in text
               for prefix in ('no ', 'without ', 'ingen ', 'uden ', 'kein '))
               for word in (term, *_RENTAL_SYNONYMS.get(term, ())))


@app.route('/api/feed')
def rental_feed():
    """Compact cards, scored from full descriptions in one catalog pass."""
    terms = _terms()
    prefs = _get_preferences()
    cards = []
    cutoff = datetime.utcnow() - timedelta(days=7)
    areas = _preferred_areas()
    for row in get_listings(active_only=request.args.get('inactive') != '1'):
        description = row.get('description') or ''
        metadata = ' '.join(row.get(k) or '' for k in ('neighborhood', 'amenities'))
        text = f"{row.get('title')} {metadata} {description} {row.get('city')}".lower()
        if any(not _mentions(text, t) for t in terms['require']) or any(_mentions(text, t) for t in terms['avoid']):
            continue
        row['matches'] = [t for t in terms['prefer'] if _mentions(text, t)]
        row['stale'] = not row.get('last_seen_at') or row['last_seen_at'] < cutoff
        area = (row.get('neighborhood') or '').lower()
        row['preferred_area'] = next((name for name in areas if name.lower() in area), None)
        row['match'] = compute_score(row, _listing_features(row, compact=True), prefs, compact=True)
        row['description'] = description.strip()[:150]
        for key in ('sent_in_email', 'bathrooms', 'posted_date'):
            row.pop(key, None)
        cards.append(row)
    response = jsonify(cards)
    response.vary.add('Accept-Encoding')
    if request.accept_encodings['gzip'] and response.content_length > 2048:
        response.set_data(gzip.compress(response.get_data(), compresslevel=2))
        response.headers['Content-Encoding'] = 'gzip'
    return response


@app.route('/cars')
def cars_page():
    """Serve the car listings page."""
    return send_from_directory('static', 'cars.html')


# Car scrapes only cover the newest few pages of a source, so most listings
# are NOT re-seen on every run. A wider window than ACTIVE_WINDOW_DAYS keeps
# them showing until a liveness check (404) or this window says otherwise.
CAR_ACTIVE_WINDOW_DAYS = 14
CAR_PAGE_SIZE = 60
CAR_SORTS = {
    'newest': 'added_at DESC, source_id',
    'price-asc': 'COALESCE(price_local, monthly_price_local) ASC NULLS LAST, added_at DESC, source_id',
    'price-desc': 'COALESCE(price_local, monthly_price_local) DESC NULLS LAST, added_at DESC, source_id',
    'year-desc': 'year DESC NULLS LAST, added_at DESC, source_id',
    'km-asc': 'mileage_km ASC NULLS LAST, added_at DESC, source_id',
    # Leases: monthly price with the down payment spread over the term, so a
    # low monthly price propped up by a big down payment doesn't look cheap,
    # and a 12-month and a 60-month contract compare fairly
    'effective-asc': ('(monthly_price_local * term_months + COALESCE(down_payment_local, 0))'
                      ' / NULLIF(term_months, 0) ASC NULLS LAST, added_at DESC, source_id'),
}


def _int_arg(name, minimum=0, maximum=None):
    """Query-string int, or None if missing/invalid. Clamped to [minimum, maximum]."""
    try:
        value = int(request.args.get(name, ''))
    except ValueError:
        return None
    value = max(value, minimum)
    return min(value, maximum) if maximum is not None else value


def get_cars(city='Copenhagen', listing_type='buy', max_price=None, min_year=None,
             max_km=None, fuel=None, gearbox=None, seller_type=None,
             added_days=None, show_unavailable=False, sort='newest',
             max_down=None, lease_kind=None, limit=CAR_PAGE_SIZE, offset=0, terms=None):
    """Filtered, sorted page of car listings plus the total match count."""
    conditions, params = [], [CAR_ACTIVE_WINDOW_DAYS, city, listing_type]
    if not show_unavailable:
        conditions.append('active')
    if max_price is not None:
        conditions.append('COALESCE(price_local, monthly_price_local) <= %s')
        params.append(max_price)
    if min_year is not None:
        conditions.append('year >= %s')
        params.append(min_year)
    if max_km is not None:
        conditions.append('mileage_km <= %s')
        params.append(max_km)
    if max_down is not None:
        conditions.append('down_payment_local <= %s')  # unknown down payment fails the filter
        params.append(max_down)
    for column, value in (('fuel', fuel), ('gearbox', gearbox), ('seller_type', seller_type),
                          ('lease_kind', lease_kind)):
        if value:
            conditions.append(f'{column} = %s')
            params.append(value)
    if added_days is not None:
        conditions.append("added_at > (NOW() AT TIME ZONE 'UTC') - make_interval(days => %s)")
        params.append(added_days)
    order = CAR_SORTS.get(sort, CAR_SORTS['newest'])
    order = _search_order(terms or {}, 'make, model, variant, location, fuel, gearbox, seller_type, lease_kind',
                          conditions, params, order)
    where = ('WHERE ' + ' AND '.join(conditions)) if conditions else ''

    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(f"""
            WITH c AS (
                SELECT source_id, source_name, city, listing_type, make, model,
                       variant, year, mileage_km, fuel, gearbox, price_local,
                       currency, price_usd, monthly_price_local, down_payment_local,
                       term_months, km_per_year, lease_kind, location,
                       seller_type, is_promoted, vat_added, url, thumbnail_url, listed_at,
                       first_seen_at, last_seen_at, status,
                       COALESCE(listed_at, first_seen_at) AS added_at,
                       (status = 'active'
                        AND last_seen_at > MAX(last_seen_at) OVER (PARTITION BY source_name)
                                           - make_interval(days => %s)) AS active
                FROM car_listings
                WHERE LOWER(city) = LOWER(%s) AND listing_type = %s
            )
            SELECT *, COUNT(*) OVER () AS total_count FROM c
            {where}
            ORDER BY {order}
            LIMIT %s OFFSET %s
        """, (*params, limit, offset))
        rows = [dict(row) for row in cur.fetchall()]

        cur.execute(
            """SELECT DISTINCT fuel FROM car_listings
               WHERE LOWER(city) = LOWER(%s) AND fuel IS NOT NULL ORDER BY fuel""",
            (city,),
        )
        fuels = [row['fuel'] for row in cur.fetchall()]

    total = rows[0]['total_count'] if rows else 0
    for row in rows:
        row.pop('total_count', None)
        for key in ('listed_at', 'first_seen_at', 'last_seen_at', 'added_at'):
            if row.get(key):
                row[key] = row[key].isoformat() + 'Z'
    return {'cars': rows, 'total': total, 'fuels': fuels}


@app.route('/api/cars')
def api_cars():
    """Car listings, filtered server-side so phones only download one page.

    Query params: city, type (buy|lease), max_price (DKK), min_year, max_km,
    fuel, gearbox (manual|automatic), seller (private|dealer), added_days,
    max_down (lease down payment, DKK), lease_kind (financial|operational),
    show_unavailable (1), sort (newest|price-asc|price-desc|year-desc|km-asc),
    limit, offset.
    """
    listing_type = request.args.get('type', 'buy')
    if listing_type not in ('buy', 'lease'):
        return jsonify({'error': "type must be 'buy' or 'lease'"}), 400
    limit = _int_arg('limit', minimum=1, maximum=200) or CAR_PAGE_SIZE
    offset = _int_arg('offset', maximum=1_000_000) or 0
    try:
        result = get_cars(
            city=request.args.get('city', 'Copenhagen'),
            listing_type=listing_type,
            max_price=_int_arg('max_price', maximum=100_000_000),
            min_year=_int_arg('min_year', maximum=3000),
            max_km=_int_arg('max_km', maximum=10_000_000),
            fuel=request.args.get('fuel') or None,
            gearbox=request.args.get('gearbox') or None,
            seller_type=request.args.get('seller') or None,
            added_days=_int_arg('added_days', minimum=1, maximum=3650),
            show_unavailable=request.args.get('show_unavailable') == '1',
            sort=request.args.get('sort', 'newest'),
            max_down=_int_arg('max_down', maximum=100_000_000),
            lease_kind=request.args.get('lease_kind') or None,
            limit=limit,
            offset=offset,
            terms=_terms(),
        )
    except Exception as e:
        print(f"Database error: {e}")
        return jsonify({'error': 'Could not load car listings'}), 500
    result.update({'limit': limit, 'offset': offset})
    return jsonify(result)


@app.route('/homes')
def homes_page():
    """Serve the homes-for-sale page."""
    return send_from_directory('static', 'homes.html')


# Each clean homes run walks the whole catalog and marks unseen homes gone.
# If runs fail partway, rows not re-seen within this window of the source's
# latest sighting show as unavailable.
HOME_ACTIVE_WINDOW_DAYS = 3
HOME_PAGE_SIZE = 40
HOME_TYPES = ('flat', 'terraced', 'villa', 'villa_flat')
ENERGY_LABELS = ('A', 'B', 'C', 'D', 'E', 'F', 'G')
HOME_SORTS = {
    'newest': 'added_at DESC NULLS LAST, first_seen_at DESC, source_id',
    'price-asc': 'price_dkk ASC, added_at DESC NULLS LAST, first_seen_at DESC, source_id',
    'price-desc': 'price_dkk DESC, added_at DESC NULLS LAST, first_seen_at DESC, source_id',
    'ppsqm-asc': 'price_per_sqm ASC NULLS LAST, added_at DESC NULLS LAST, first_seen_at DESC, source_id',
    'monthly-asc': 'est_monthly_cash_dkk ASC NULLS LAST, added_at DESC NULLS LAST, first_seen_at DESC, source_id',
    # Biggest drop since first seen, as a share of the first price
    'drop-desc': 'drop_pct DESC NULLS LAST, added_at DESC NULLS LAST, first_seen_at DESC, source_id',
}

# USD per DKK from the app's CurrencyService (Frankfurter, else its fallback
# rate). Cached here so page views don't wait on Frankfurter more than once
# per window, even while Frankfurter is down.
_USD_RATE_TTL_SECONDS = 6 * 3600
_usd_rate_cache = {'rate': None, 'at': 0.0}


_rate_lock = threading.Lock()


def _refresh_usd_rate():
    try:
        usd = CurrencyService().convert_to_usd(1_000_000, 'DKK')
        if usd:
            _usd_rate_cache.update(rate=usd / 1_000_000, at=time.time())
    except Exception:
        app.logger.exception("USD rate lookup failed")
    finally:
        _rate_lock.release()


def _usd_per_dkk():
    # Serve a cached estimate immediately, even during a cold start.
    now = time.time()
    if now - _usd_rate_cache['at'] > _USD_RATE_TTL_SECONDS and _rate_lock.acquire(False):
        _usd_rate_cache['at'] = now - _USD_RATE_TTL_SECONDS + 300  # retry failures in 5 min
        threading.Thread(target=_refresh_usd_rate, daemon=True).start()
    return _usd_rate_cache['rate'] or CurrencyService.FALLBACK_RATES['DKK_USD']


def _home_money(row):
    """Derived money figures for one home row (DKK unless named _usd)."""
    price, sqm = row['price_dkk'], row.get('sqm')
    per_sqm = round(price / sqm) if sqm else None
    average = home_costs.municipality_average_per_sqm(row.get('municipality'), row['property_type'])
    first = row.get('first_price_dkk') or price
    drop = first - price if first > price else 0
    return {
        'sqft': round(sqm * home_costs.SQFT_PER_SQM) if sqm else None,
        'price_per_sqm': per_sqm,
        'municipality_avg_per_sqm': average,
        'vs_municipality_pct': round((per_sqm / average - 1) * 100, 1) if per_sqm and average else None,
        'monthly': home_costs.estimate_monthly_cost(price, row.get('monthly_owner_expenses_dkk'),
                                                    row.get('property_type')),
        'cash_needed': home_costs.cash_needed(price),
        'price_dropped': drop > 0,
        'price_drop_dkk': drop,
        'price_drop_pct': round(drop / first * 100, 1) if drop else 0,
    }


def get_homes(max_price=None, min_sqm=None, max_sqm=None, min_rooms=None,
              property_type=None, municipality=None, postcode=None,
              max_price_per_sqm=None, energy_label=None, added_days=None,
              show_unavailable=False, sort='newest', limit=HOME_PAGE_SIZE, offset=0, terms=None):
    """Filtered, sorted page of homes for sale plus the total match count."""
    conditions, params = [], [HOME_ACTIVE_WINDOW_DAYS]
    if not show_unavailable:
        conditions.append('active')
    for clause, value in (('price_dkk <= %s', max_price), ('sqm >= %s', min_sqm),
                          ('sqm <= %s', max_sqm), ('rooms >= %s', min_rooms),
                          ('price_per_sqm <= %s', max_price_per_sqm),
                          ('property_type = %s', property_type),
                          ('municipality = %s', municipality),
                          ('postcode = %s', postcode)):
        if value is not None:
            conditions.append(clause)
            params.append(value)
    if energy_label:
        # "C" means C or better; homes with no known label don't match
        conditions.append('UPPER(LEFT(energy_label, 1)) = ANY(%s)')
        params.append(list(ENERGY_LABELS[:ENERGY_LABELS.index(energy_label) + 1]))
    if added_days is not None:
        conditions.append("added_at > (NOW() AT TIME ZONE 'UTC') - make_interval(days => %s)")
        params.append(added_days)
    order = HOME_SORTS.get(sort, HOME_SORTS['newest'])
    order = _search_order(terms or {}, 'address, city, municipality, postcode, property_type, headline',
                          conditions, params, order)
    where = ('WHERE ' + ' AND '.join(conditions)) if conditions else ''

    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(f"""
            WITH h AS (
                SELECT source_id, source_name, url, address, street, postcode, city,
                       municipality, property_type, sqm, rooms, year_built, price_dkk,
                       first_price_dkk, previous_price_dkk, price_changed_at,
                       monthly_owner_expenses_dkk, est_monthly_cash_dkk, energy_label,
                       latitude, longitude, is_external, broker, headline, thumbnail_url,
                       listed_at, first_seen_at, last_seen_at, status, under_offer,
                       -- Homes from a source's first import were already on the
                       -- market; first_seen_at would make them all look new
                       COALESCE(listed_at, CASE WHEN first_seen_at >
                           MIN(first_seen_at) OVER (PARTITION BY source_name) + INTERVAL '12 hours'
                           THEN first_seen_at END) AS added_at,
                       price_dkk::float / NULLIF(sqm, 0) AS price_per_sqm,
                       (first_price_dkk - price_dkk)::float / NULLIF(first_price_dkk, 0) AS drop_pct,
                       (status = 'active'
                        AND last_seen_at > MAX(last_seen_at) OVER (PARTITION BY source_name)
                                           - make_interval(days => %s)) AS active
                FROM home_listings
            )
            SELECT *, COUNT(*) OVER () AS total_count FROM h
            {where}
            ORDER BY {order}
            LIMIT %s OFFSET %s
        """, (*params, limit, offset))
        rows = [dict(row) for row in cur.fetchall()]

        cur.execute("""SELECT DISTINCT municipality FROM home_listings
                       WHERE municipality IS NOT NULL ORDER BY municipality""")
        municipalities = [row['municipality'] for row in cur.fetchall()]
        cur.execute("SELECT MAX(last_seen_at) AS as_of FROM home_listings")
        as_of = cur.fetchone()['as_of']

    total = rows[0]['total_count'] if rows else 0
    for row in rows:
        for key in ('total_count', 'drop_pct', 'price_per_sqm'):
            row.pop(key, None)
        row.update(_home_money(row))
        for key in ('listed_at', 'first_seen_at', 'last_seen_at', 'added_at', 'price_changed_at'):
            if row.get(key):
                row[key] = row[key].isoformat() + 'Z'
    return {'homes': rows, 'total': total, 'municipalities': municipalities,
            'data_as_of': as_of.isoformat() + 'Z' if as_of else None}


@app.route('/api/homes')
def api_homes():
    """Homes for sale, filtered server-side so phones only download one page.

    Query params: max_price (DKK), min_sqm, max_sqm, min_rooms,
    type (flat|terraced|villa|villa_flat), municipality, postcode,
    max_ppsqm (DKK per m2), energy (A-G: that label or better), added_days,
    show_unavailable (1), sort (newest|price-asc|price-desc|ppsqm-asc|
    monthly-asc|drop-desc), limit, offset.

    Also returns usd_per_dkk and the cost-estimate assumptions.
    """
    property_type = request.args.get('type') or None
    if property_type is not None and property_type not in HOME_TYPES:
        return jsonify({'error': f"type must be one of {', '.join(HOME_TYPES)}"}), 400
    energy = (request.args.get('energy') or '').strip().upper() or None
    if energy is not None and energy not in ENERGY_LABELS:
        return jsonify({'error': 'energy must be a letter A-G'}), 400
    postcode = (request.args.get('postcode') or '').strip() or None
    if postcode is not None and not re.fullmatch(r'\d{4}', postcode):
        return jsonify({'error': 'postcode must be 4 digits'}), 400
    limit = _int_arg('limit', minimum=1, maximum=200) or HOME_PAGE_SIZE
    offset = _int_arg('offset', maximum=1_000_000) or 0
    try:
        result = get_homes(
            max_price=_int_arg('max_price', maximum=1_000_000_000),
            min_sqm=_int_arg('min_sqm', maximum=100_000),
            max_sqm=_int_arg('max_sqm', maximum=100_000),
            min_rooms=_int_arg('min_rooms', maximum=100),
            property_type=property_type,
            municipality=(request.args.get('municipality') or '').strip()[:100] or None,
            postcode=postcode,
            max_price_per_sqm=_int_arg('max_ppsqm', maximum=10_000_000),
            energy_label=energy,
            added_days=_int_arg('added_days', minimum=1, maximum=3650),
            show_unavailable=request.args.get('show_unavailable') == '1',
            sort=request.args.get('sort', 'newest'),
            limit=limit,
            offset=offset,
            terms=_terms(),
        )
    except Exception as e:
        print(f"Database error: {e}")
        return jsonify({'error': 'Could not load homes'}), 500
    result.update({
        'limit': limit,
        'offset': offset,
        'usd_per_dkk': _usd_per_dkk(),
        'sqft_per_sqm': home_costs.SQFT_PER_SQM,
        'assumptions': home_costs.assumptions(),
    })
    return jsonify(result)


@app.route('/api/listing/<path:source_id>')
def api_listing(source_id):
    """Return a single listing."""
    listing = get_listing(source_id)
    if listing:
        return jsonify(listing)
    return jsonify({'error': 'Listing not found'}), 404


@app.route('/api/listing/<path:source_id>/comments', methods=['GET'])
def api_get_comments(source_id):
    """Get comments for a listing."""
    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT id, author, text, created_at
                FROM comments
                WHERE listing_id = %s
                ORDER BY created_at DESC
            """, (source_id,))
            rows = cur.fetchall()
        return jsonify([dict(row) for row in rows])
    except Exception as e:
        print(f"Error getting comments: {e}")
        return jsonify([])


@app.route('/api/listing/<path:source_id>/comments', methods=['POST'])
def api_post_comment(source_id):
    """Add a comment to a listing."""
    data = request.get_json() or {}
    text = data.get('text', '').strip()
    author = data.get('author', '').strip() or 'Anonymous'

    if not text:
        return jsonify({'error': 'Comment text is required'}), 400

    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO comments (listing_id, author, text, created_at)
                VALUES (%s, %s, %s, %s)
            """, (source_id, author, text, datetime.utcnow()))
        return jsonify({'success': True})
    except Exception as e:
        print(f"Error posting comment: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/listing/<path:source_id>/ratings', methods=['GET'])
def api_get_ratings(source_id):
    """Get ratings for a listing."""
    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT author, rating, created_at
                FROM ratings
                WHERE listing_id = %s
            """, (source_id,))
            rows = cur.fetchall()
        return jsonify([dict(row) for row in rows])
    except Exception as e:
        print(f"Error getting ratings: {e}")
        return jsonify([])


@app.route('/api/listing/<path:source_id>/ratings', methods=['POST'])
def api_post_rating(source_id):
    """Upsert a rating for a listing."""
    data = request.get_json() or {}
    author = data.get('author', '').strip()
    rating = data.get('rating', '').strip()

    if not author or not rating:
        return jsonify({'error': 'Author and rating are required'}), 400

    if rating not in ('happy', 'neutral', 'sad'):
        return jsonify({'error': 'Rating must be happy, neutral, or sad'}), 400

    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO ratings (listing_id, author, rating, created_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT(listing_id, author) DO UPDATE SET rating = EXCLUDED.rating, created_at = EXCLUDED.created_at
            """, (source_id, author, rating, datetime.utcnow()))
        return jsonify({'success': True})
    except Exception as e:
        print(f"Error posting rating: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/ratings')
def api_all_ratings():
    """Return all rated listings with their ratings."""
    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT r.listing_id, r.author, r.rating,
                       l.title, l.price_usd, l.city, l.source_name, l.thumbnail_url
                FROM ratings r
                JOIN seen_listings l ON r.listing_id = l.source_id
                ORDER BY r.created_at DESC
            """)
            rows = cur.fetchall()

        # Group by listing
        listings = {}
        for row in rows:
            row = dict(row)
            lid = row['listing_id']
            if lid not in listings:
                listings[lid] = {
                    'source_id': lid,
                    'title': row['title'],
                    'price_usd': row['price_usd'],
                    'city': row['city'],
                    'source_name': row['source_name'],
                    'thumbnail_url': row['thumbnail_url'],
                    'ratings': {}
                }
            listings[lid]['ratings'][row['author']] = row['rating']

        return jsonify(list(listings.values()))
    except Exception as e:
        print(f"Error getting all ratings: {e}")
        return jsonify([])


@app.route('/api/listing/<path:source_id>/images')
def api_listing_images(source_id):
    """Scrape images from the original listing URL."""
    import re
    import requests
    from urllib.parse import urljoin
    from bs4 import BeautifulSoup

    listing = get_listing(source_id)
    if not listing:
        return jsonify({'error': 'Listing not found', 'images': []}), 404

    url = listing.get('url')
    if not url or url == '#':
        return jsonify({'images': [], 'error': 'No valid URL for this listing'})

    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        }
        response = requests.get(url, headers=headers, timeout=15)
        response.raise_for_status()

        soup = BeautifulSoup(response.text, 'html.parser')
        images = []

        # Craigslist: look for gallery images
        for img in soup.select('.gallery img, .swipe img, #thumbs a, .slide img'):
            src = img.get('src') or img.get('data-src') or img.get('href')
            if src:
                # Convert thumbnail URL to full-size URL
                if '50x50c' in src:
                    src = src.replace('50x50c', '600x450')
                elif '300x300' in src:
                    src = src.replace('300x300', '600x450')
                src = urljoin(url, src)
                if src not in images:
                    images.append(src)

        # Also check for image links in anchors
        for a in soup.select('a[href*="images.craigslist.org"]'):
            href = a.get('href')
            if href and href not in images:
                images.append(href)

        # Look for images in script tags (common pattern)
        for script in soup.select('script'):
            text = script.get_text()
            img_urls = re.findall(r'https://images\.craigslist\.org/[^\s"\'<>]+\.jpg', text)
            for img_url in img_urls:
                if img_url not in images:
                    images.append(img_url)

        # Generic fallback: any large images on the page
        if not images:
            for img in soup.select('img[src*="http"]'):
                src = img.get('src')
                if src and ('jpg' in src or 'jpeg' in src or 'png' in src):
                    src = urljoin(url, src)
                    if src not in images:
                        images.append(src)

        # Backfill thumbnail if listing doesn't have one
        if images and not listing.get('thumbnail_url'):
            try:
                with get_connection() as conn:
                    cur = conn.cursor()
                    cur.execute(
                        "UPDATE seen_listings SET thumbnail_url = %s WHERE source_id = %s AND thumbnail_url IS NULL",
                        (images[0], source_id),
                    )
            except Exception as e:
                print(f"Error backfilling thumbnail: {e}")

        return jsonify({'images': images[:20]})  # Limit to 20 images

    except requests.RequestException as e:
        print(f"Error fetching images from {url}: {e}")
        return jsonify({'images': [], 'error': str(e)})
    except Exception as e:
        print(f"Error parsing images: {e}")
        return jsonify({'images': [], 'error': str(e)})


##############################################################################
# Geocoding helpers
##############################################################################

# Track last Nominatim request time (1 req/sec policy)
_last_nominatim_request = 0.0


def _extract_location_hints(title, description):
    """Extract neighborhood/location hints from title and description text."""
    hints = []
    text = f"{title or ''} {description or ''}"

    # Parenthesized text: "(Upper East Side)" or "(Williamsburg)"
    for match in re.findall(r'\(([^)]{3,40})\)', text):
        # Skip things that look like prices, sizes, or common non-location parens
        if re.search(r'\d{3,}|\$|sq\s*ft|bed|bath|br\b|ba\b', match, re.IGNORECASE):
            continue
        hints.append(match.strip())

    # "in {neighborhood}" pattern
    for match in re.findall(r'\bin\s+([A-Z][A-Za-z\s]{2,30})(?:\s*[,\-.|!]|\s*$)', text):
        hints.append(match.strip())

    # "near {landmark}" pattern
    for match in re.findall(r'\bnear\s+([A-Z][A-Za-z\s]{2,30})(?:\s*[,\-.|!]|\s*$)', text):
        hints.append(match.strip())

    return hints


def geocode_listing(listing):
    """Try to geocode a listing using Nominatim from title/description hints.

    Returns (lat, lng) or (None, None).
    """
    global _last_nominatim_request

    city = listing.get('city', '')
    neighborhood = listing.get('neighborhood')

    # Build list of search queries to try, best first
    queries = []
    if neighborhood:
        queries.append(f"{neighborhood}, {city}")

    hints = _extract_location_hints(listing.get('title'), listing.get('description'))
    for hint in hints:
        queries.append(f"{hint}, {city}")

    if not queries:
        return None, None

    headers = {"User-Agent": "FindApartment/1.0 (apartment search tool)"}

    for query in queries[:3]:  # Try at most 3 queries
        # Respect Nominatim rate limit (1 req/sec)
        now = time.time()
        wait = 1.0 - (now - _last_nominatim_request)
        if wait > 0:
            time.sleep(wait)

        try:
            resp = http_requests.get(
                "https://nominatim.openstreetmap.org/search",
                params={"q": query, "format": "json", "limit": 1},
                headers=headers,
                timeout=10,
            )
            _last_nominatim_request = time.time()
            resp.raise_for_status()
            results = resp.json()
            if results:
                lat = float(results[0]["lat"])
                lng = float(results[0]["lon"])
                return lat, lng
        except Exception as e:
            print(f"Nominatim error for '{query}': {e}")
            _last_nominatim_request = time.time()

    return None, None


@app.route('/api/listing/<path:source_id>/geocode')
def api_listing_geocode(source_id):
    """Geocode a listing by extracting location hints and querying Nominatim.

    Returns cached coords if available; otherwise geocodes, saves to DB, and returns.
    """
    listing = get_listing(source_id)
    if not listing:
        return jsonify({'error': 'Listing not found'}), 404

    # Already has coords — return immediately
    if listing.get('latitude') and listing.get('longitude'):
        return jsonify({
            'latitude': listing['latitude'],
            'longitude': listing['longitude'],
            'source': 'original',
        })

    # Try geocoding
    lat, lng = geocode_listing(listing)

    if lat is not None and lng is not None:
        # Cache in DB
        try:
            with get_connection() as conn:
                cur = conn.cursor()
                cur.execute(
                    "UPDATE seen_listings SET latitude = %s, longitude = %s WHERE source_id = %s",
                    (lat, lng, source_id),
                )
        except Exception as e:
            print(f"Error saving geocoded coords: {e}")

        return jsonify({
            'latitude': lat,
            'longitude': lng,
            'source': 'geocoded',
        })

    # No reliable location available
    return jsonify({
        'latitude': None,
        'longitude': None,
        'source': 'none',
    })


##############################################################################
# Scoring & Description helpers
##############################################################################

# City suitability data (server-side mirror of listing.html JS data)
CITY_SUITABILITY = {
    'New York City': {
        'immigration': 3, 'work': 3, 'weather': 2, 'family_access': 3,
        'calmness': 1, 'culture': 3, 'healthy_food': 3, 'fitness': 3,
        'cost': 1, 'quality_of_life': 3,
    },
    'Los Angeles': {
        'immigration': 3, 'work': 3, 'weather': 3, 'family_access': 2,
        'calmness': 2, 'culture': 3, 'healthy_food': 3, 'fitness': 2,
        'cost': 1, 'quality_of_life': 2,
    },
    'Dubai': {
        'immigration': 3, 'work': 2, 'weather': 2, 'family_access': 1,
        'calmness': 3, 'culture': 2, 'healthy_food': 3, 'fitness': 3,
        'cost': 2, 'quality_of_life': 3,
    },
    'Lisbon': {
        'immigration': 2, 'work': 2, 'weather': 3, 'family_access': 2,
        'calmness': 3, 'culture': 3, 'healthy_food': 3, 'fitness': 2,
        'cost': 3, 'quality_of_life': 3,
    },
    'Copenhagen': {
        'immigration': 3, 'work': 2, 'weather': 1, 'family_access': 2,
        'calmness': 3, 'culture': 3, 'healthy_food': 3, 'fitness': 3,
        'cost': 1, 'quality_of_life': 3,
    },
    'Bali': {
        'immigration': 3, 'work': 2, 'weather': 3, 'family_access': 1,
        'calmness': 3, 'culture': 3, 'healthy_food': 3, 'fitness': 2,
        'cost': 3, 'quality_of_life': 3,
    },
}

# Approximate median rents per city (USD/month)
CITY_MEDIAN_RENT = {
    'New York City': 3200,
    'Los Angeles': 2800,
    'Dubai': 2000,
    'Lisbon': 1200,
    'Copenhagen': 1800,
    'Berlin': 1700,  # ~EUR 1,500 warm for a new 2-room lease
    'Bali': 800,
}

POSITIVE_VIBES = [
    'spacious', 'bright', 'modern', 'renovated', 'quiet', 'luxury',
    'charming', 'stunning', 'gorgeous', 'beautiful', 'sunny', 'cozy',
    'elegant', 'pristine', 'designer', 'premium', 'penthouse',
]

RED_FLAGS = ['basement', 'no windows', 'windowless', 'sublet only', 'temporary']


@lru_cache(maxsize=4096)
def extract_features(title, description, compact=False):
    """Parse title + description text and return a dict of detected features."""
    text = f"{title or ''} {description or ''}".lower()

    # Only the detail page uses dimensions from free text.
    bedrooms = bathrooms = sqft = None
    if not compact:
        # Bedrooms
        if 'studio' in text:
            bedrooms = 0
        else:
            m = re.search(r'(\d+)\s*(?:bed|bedroom|br|bd)\b', text)
            if m:
                bedrooms = int(m.group(1))

        # Bathrooms
        m = re.search(r'(\d+)\s*(?:bath|ba)\b', text)
        if m:
            bathrooms = int(m.group(1))

        # Square footage
        m = re.search(r'(\d[\d,]*)\s*(?:sq\.?\s*ft|sf|sqft)\b', text)
        if m:
            sqft = int(m.group(1).replace(',', ''))

    # Boolean features via keyword search
    def has_keyword(*keywords):
        return any(kw in text for kw in keywords)

    features = {
        'bedrooms': bedrooms,
        'bathrooms': bathrooms,
        'sqft': sqft,
        'has_laundry': (has_keyword('laundry', 'dryer', 'w/d') or 'vaskemaskine' in text.replace('opvaskemaskine', '')
                        or 'washer' in text.replace('dishwasher', '').replace('dish washer', '')),
        'has_dishwasher': has_keyword('dishwasher', 'dish washer', 'opvaskemaskine'),
        'has_outdoor': has_keyword('balcony', 'altan', 'terrasse', 'outdoor', 'terrace', 'patio', 'roof', 'garden', 'yard', 'deck'),
        'has_doorman': has_keyword('doorman', 'concierge'),
        'has_elevator': has_keyword('elevator', 'lift'),
        'has_gym': has_keyword('gym', 'fitness center', 'fitness centre'),
        'has_parking': has_keyword('parking', 'garage'),
        'is_furnished': 'furnished' in text and not has_keyword('unfurnished', 'not furnished'),
        'no_broker_fee': has_keyword('no fee', 'no broker', 'owner direct', 'no commission'),
        'pets_allowed': (has_keyword('pet friendly', 'pet-friendly', 'cat friendly', 'dog friendly',
                                     'pets ok', 'pets allowed', 'husdyr tilladt')
                         and not has_keyword('no pets', 'no pet ', 'ingen husdyr')),
        'positive_vibes': [w for w in POSITIVE_VIBES if w in text],
        'red_flags': [w for w in RED_FLAGS if w in text],
    }
    return features


def _match_city(city_name):
    """Find best-matching city key from our data dicts."""
    if not city_name:
        return None
    for key in CITY_SUITABILITY:
        if key.lower() in city_name.lower() or city_name.lower() in key.lower():
            return key
    return None


def _get_preferences():
    """Analyze existing ratings to build a preference profile."""
    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT r.listing_id, r.author, r.rating,
                       l.title, l.price_usd, l.city, l.description, l.amenities
                FROM ratings r
                JOIN seen_listings l ON r.listing_id = l.source_id
            """)
            rows = [dict(row) for row in cur.fetchall()]
    except Exception:
        rows = []

    if not rows:
        return {'has_data': False}

    happy_prices = []
    city_scores = {}
    feature_happy = {}
    feature_sad = {}

    for row in rows:
        rating = row['rating']
        price = row.get('price_usd')
        city = row.get('city', '')
        features = _listing_features(row, compact=True)

        if rating == 'happy':
            if price:
                happy_prices.append(price)
            city_scores[city] = city_scores.get(city, 0) + 1
            for k, v in features.items():
                if isinstance(v, bool) and v:
                    feature_happy[k] = feature_happy.get(k, 0) + 1
        elif rating == 'sad':
            city_scores[city] = city_scores.get(city, 0) - 1
            for k, v in features.items():
                if isinstance(v, bool) and v:
                    feature_sad[k] = feature_sad.get(k, 0) + 1

    ideal_price = sum(happy_prices) / len(happy_prices) if happy_prices else None

    # Features that appear often in happy but not sad listings
    boosted_features = []
    for feat in feature_happy:
        happy_ct = feature_happy.get(feat, 0)
        sad_ct = feature_sad.get(feat, 0)
        if happy_ct > sad_ct:
            boosted_features.append(feat)

    return {
        'has_data': True,
        'ideal_price': ideal_price,
        'city_scores': city_scores,
        'boosted_features': boosted_features,
        'avoided_features': [k for k in feature_sad if feature_sad[k] > feature_happy.get(k, 0)],
    }


def compute_score(listing, features, preferences, compact=False):
    """Compute a 0-100 match score for a listing."""
    city = listing.get('city', '')
    price = listing.get('price_usd')
    city_key = _match_city(city)

    # --- City fit (25 points) ---
    if city_key and city_key in CITY_SUITABILITY:
        vals = list(CITY_SUITABILITY[city_key].values())
        city_fit = (sum(vals) / len(vals)) / 3.0 * 25
    else:
        city_fit = 12  # neutral fallback

    # --- Price value (25 points) ---
    median = CITY_MEDIAN_RENT.get(city_key, 2500) if city_key else 2500
    if price:
        ratio = price / median
        if ratio <= 0.8:
            price_score = 25
        elif ratio <= 1.0:
            price_score = 20
        elif ratio <= 1.2:
            price_score = 15
        elif ratio <= 1.5:
            price_score = 10
        else:
            price_score = 5
        # Learned adjustment
        if preferences.get('has_data') and preferences.get('ideal_price'):
            ideal = preferences['ideal_price']
            diff = abs(price - ideal) / ideal
            if diff < 0.1:
                price_score = min(25, price_score + 5)
            elif diff > 0.5:
                price_score = max(0, price_score - 3)
    else:
        price_score = 12

    # --- Features (25 points) ---
    desirable = [
        'has_laundry', 'has_dishwasher', 'has_outdoor', 'has_doorman',
        'has_elevator', 'has_gym', 'has_parking', 'is_furnished',
        'no_broker_fee', 'pets_allowed',
    ]
    feat_count = sum(1 for f in desirable if features.get(f))
    feature_score = min(25, feat_count * 3)

    # --- Vibe / quality (15 points) ---
    vibe_count = len(features.get('positive_vibes', []))
    red_count = len(features.get('red_flags', []))
    vibe_score = min(15, vibe_count * 3) - (red_count * 5)
    vibe_score = max(0, vibe_score)

    # --- Preference match (10 points) ---
    pref_score = 0
    if preferences.get('has_data'):
        boosted = preferences.get('boosted_features', [])
        pref_hits = sum(1 for f in boosted if features.get(f))
        misses = sum(1 for f in preferences.get('avoided_features', []) if features.get(f))
        pref_score = max(-10, min(10, (pref_hits - misses) * 3))
        # City preference bonus
        city_pref = preferences.get('city_scores', {}).get(city, 0)
        if city_pref:
            pref_score = max(-10, min(10, pref_score + (2 if city_pref > 0 else -2)))

    total = round(city_fit + price_score + feature_score + vibe_score + pref_score)
    total = max(0, min(100, total))

    # Label
    if total >= 85:
        label = 'Great Match'
    elif total >= 70:
        label = 'Good Match'
    elif total >= 50:
        label = 'Decent'
    elif total >= 35:
        label = 'Below Average'
    else:
        label = 'Poor Match'

    if compact:
        return {'score': total, 'label': label}

    # Pros / Cons
    pros = []
    cons = []
    if features.get('has_laundry'):
        pros.append('Laundry mentioned')
    if features.get('has_outdoor'):
        pros.append('Outdoor space')
    if features.get('no_broker_fee'):
        pros.append('No broker fee')
    if features.get('has_dishwasher'):
        pros.append('Dishwasher')
    if features.get('has_doorman'):
        pros.append('Doorman building')
    if features.get('has_elevator'):
        pros.append('Elevator')
    if features.get('has_gym'):
        pros.append('Gym access')
    if features.get('has_parking'):
        pros.append('Parking')
    if features.get('is_furnished'):
        pros.append('Furnished')
    if features.get('pets_allowed'):
        pros.append('Pets allowed')
    vibes = features.get('positive_vibes', [])
    if vibes:
        pros.append(', '.join(v.capitalize() for v in vibes[:3]))

    if price and city_key and price > CITY_MEDIAN_RENT.get(city_key, 2500):
        cons.append('Above average price for area')
    if not features.get('has_laundry'):
        cons.append('No laundry mentioned')
    if not features.get('has_parking'):
        cons.append('No parking mentioned')
    for flag in features.get('red_flags', []):
        cons.append(flag.capitalize())

    # Summary
    beds_str = f"{features['bedrooms']}BR" if features.get('bedrooms') is not None else 'apartment'
    if features.get('bedrooms') == 0:
        beds_str = 'studio'
    vibe_adj = vibes[0].capitalize() if vibes else 'Nice'
    price_adj = 'great' if price_score >= 22 else ('fair' if price_score >= 18 else 'high')
    city_short = city_key or city or 'Unknown'
    top_feats = ', '.join(pros[:2]) if pros else 'basic amenities'
    summary = f"{vibe_adj} {beds_str} in {city_short} at a {price_adj} price. Has {top_feats}."

    return {
        'score': total,
        'label': label,
        'summary': summary,
        'pros': pros[:6],
        'cons': cons[:4],
        'breakdown': {
            'city_fit': round(city_fit),
            'price': round(price_score),
            'features': round(feature_score),
            'vibe': round(vibe_score),
            'preference': round(pref_score),
        },
    }


def scrape_description(listing):
    """Scrape description and thumbnail from the original listing URL.

    Returns (description, thumbnail_url) tuple.
    """
    import requests
    from bs4 import BeautifulSoup

    url = listing.get('url')
    if not url or url == '#':
        return None, None

    headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }

    try:
        response = requests.get(url, headers=headers, timeout=15)
        response.raise_for_status()
    except Exception:
        return None, None

    soup = BeautifulSoup(response.text, 'html.parser')
    source = (listing.get('source_name') or '').lower()
    description = None
    thumbnail_url = None

    # Craigslist
    if 'craigslist' in source or 'craigslist.org' in url:
        body = soup.select_one('#postingbody')
        if body:
            # Remove QR code div and boilerplate
            for tag in body.select('.print-qrcode-container, .print-information'):
                tag.decompose()
            description = body.get_text(separator='\n').strip()

        # Extract thumbnail from detail page images
        img_urls = re.findall(
            r'https://images\.craigslist\.org/[^\s"\'<>]+\.jpg',
            response.text,
        )
        for img_url in img_urls:
            if '50x50c' not in img_url:
                thumbnail_url = img_url
                break

    # Lejebolig
    elif 'lejebolig' in source or 'lejebolig' in url:
        parts = []
        for sel in ['.description', '.lease-description']:
            el = soup.select_one(sel)
            if el:
                parts.append(el.get_text(separator='\n').strip())
        if parts:
            description = '\n\n'.join(parts)

    # PropertyFinder / FindProperties — __NEXT_DATA__ JSON
    elif any(s in source for s in ['propertyfinder', 'findproperties']) or 'propertyfinder' in url:
        script = soup.select_one('script#__NEXT_DATA__')
        if script:
            try:
                data = json.loads(script.string)
                # Navigate common Next.js structures
                props = data.get('props', {}).get('pageProps', {})
                desc = (props.get('description') or props.get('description_en')
                        or props.get('listing', {}).get('description', ''))
                if desc:
                    description = desc
            except (json.JSONDecodeError, AttributeError):
                pass

    # Generic fallback for description
    if not description:
        # Try meta description
        meta = soup.select_one('meta[name="description"]')
        if meta and meta.get('content'):
            description = meta['content']
        else:
            # Find first large paragraph
            for p in soup.select('p'):
                text = p.get_text().strip()
                if len(text) > 100:
                    description = text
                    break

    # Generic fallback for thumbnail
    if not thumbnail_url:
        og_img = soup.select_one('meta[property="og:image"]')
        if og_img and og_img.get('content'):
            thumbnail_url = og_img['content']

    return description, thumbnail_url


##############################################################################
# New API endpoints: descriptions, scoring, preferences
##############################################################################

@app.route('/api/listing/<path:source_id>/description')
def api_listing_description(source_id):
    """Scrape & cache description, extract features."""
    listing = get_listing(source_id)
    if not listing:
        return jsonify({'error': 'Listing not found'}), 404

    description = listing.get('description')

    # If not cached, scrape and store (also grabs thumbnail)
    if not description:
        description, thumbnail_url = scrape_description(listing)
        if description or thumbnail_url:
            try:
                with get_connection() as conn:
                    cur = conn.cursor()
                    cur.execute(
                        """UPDATE seen_listings
                           SET description = COALESCE(description, %s),
                               thumbnail_url = COALESCE(thumbnail_url, %s)
                           WHERE source_id = %s""",
                        (description, thumbnail_url, source_id),
                    )
            except Exception as e:
                print(f"Error saving description/thumbnail: {e}")

    features = extract_features(listing.get('title', ''), description)
    return jsonify({'description': description or '', 'features': features})


@app.route('/api/listing/<path:source_id>/score')
def api_listing_score(source_id):
    """Compute match score for a listing."""
    listing = get_listing(source_id)
    if not listing:
        return jsonify({'error': 'Listing not found'}), 404

    features = _listing_features(listing)
    preferences = _get_preferences()
    result = compute_score(listing, features, preferences)
    return jsonify(result)


@app.route('/api/scores')
def api_bulk_scores():
    """Bulk scores for all listings (main page)."""
    listings = get_listings()
    preferences = _get_preferences()
    scores = {}
    for listing in listings:
        features = _listing_features(listing)
        result = compute_score(listing, features, preferences)
        scores[listing['source_id']] = {
            'score': result['score'],
            'label': result['label'],
        }
    return jsonify(scores)


@app.route('/api/preferences')
def api_preferences():
    """Learned preference profile from ratings."""
    prefs = _get_preferences()
    return jsonify(prefs)


@app.route('/api/stats')
def api_stats():
    """Return listing statistics."""
    listings = get_listings()

    cities = {}
    sources = {}

    for listing in listings:
        city = listing.get('city', 'Unknown')
        source = listing.get('source_name', 'Unknown')

        cities[city] = cities.get(city, 0) + 1
        sources[source] = sources.get(source, 0) + 1

    # Check if using sample data
    is_demo = len(listings) > 0 and listings[0].get('source_id', '').startswith('demo_')

    return jsonify({
        'total': len(listings),
        'by_city': cities,
        'by_source': sources,
        'is_demo': is_demo
    })


@app.route('/api/backfill-thumbnails', methods=['POST'])
def api_backfill_thumbnails():
    """Bulk backfill thumbnails for listings that are missing them.

    Scrapes each listing's detail page to extract a thumbnail URL,
    then saves it to the DB. Returns counts of updated/failed/skipped.
    """
    import requests as req
    from bs4 import BeautifulSoup

    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT source_id, source_name, url
                FROM seen_listings
                WHERE thumbnail_url IS NULL AND url IS NOT NULL AND url != '#'
            """)
            rows = [dict(r) for r in cur.fetchall()]
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    if not rows:
        return jsonify({'message': 'All listings already have thumbnails', 'updated': 0})

    headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }

    updated = 0
    failed = 0

    for row in rows:
        source_id = row['source_id']
        url = row['url']
        thumbnail = None

        try:
            resp = req.get(url, headers=headers, timeout=15)
            resp.raise_for_status()

            # Craigslist: find images from response text
            if 'craigslist' in (row.get('source_name') or '') or 'craigslist.org' in url:
                img_urls = re.findall(
                    r'https://images\.craigslist\.org/[^\s"\'<>]+\.jpg',
                    resp.text,
                )
                for img_url in img_urls:
                    if '50x50c' not in img_url:
                        thumbnail = img_url
                        break
            else:
                soup = BeautifulSoup(resp.text, 'html.parser')
                og_img = soup.select_one('meta[property="og:image"]')
                if og_img and og_img.get('content'):
                    thumbnail = og_img['content']

            if thumbnail:
                with get_connection() as conn:
                    cur = conn.cursor()
                    cur.execute(
                        "UPDATE seen_listings SET thumbnail_url = %s WHERE source_id = %s",
                        (thumbnail, source_id),
                    )
                updated += 1

            time.sleep(0.5)  # Rate limit

        except Exception as e:
            failed += 1
            print(f"Backfill failed for {source_id}: {e}")

    return jsonify({
        'total': len(rows),
        'updated': updated,
        'failed': failed,
        'skipped': len(rows) - updated - failed,
    })


@app.route('/api/fetch', methods=['POST'])
def api_fetch():
    """Trigger a fetch of new listings across every source configured for the city."""
    data = request.get_json() or {}
    city = data.get('city', 'nyc')

    # Cities with at least one working scraper. The actual source list per
    # city comes from config/config.yaml, not from this endpoint.
    working_cities = {'nyc', 'la', 'dubai', 'copenhagen', 'berlin', 'lisbon', 'bali', 'sri_lanka'}

    if city not in working_cities:
        return jsonify({
            'success': False,
            'error': f'No working scraper for {city} yet. Only NYC, LA, Dubai, Copenhagen, Berlin, Lisbon, Bali, and Sri Lanka have real listings.'
        }), 400

    return _start_fetch(f'apartments:{city}', ['--city', city], cooldown_minutes=APARTMENT_FETCH_COOLDOWN_MINUTES,
                        timeout=APARTMENT_FETCH_TIMEOUT_SECONDS)

CAR_SOURCES = ('dba', 'findleasing')
# One fetch per source per window: these hit third-party sites, and the
# endpoint is public.
# Runs are slower on Replit than locally (remote DB round trips per row):
# a DBA run took >8 min there. Cooldowns must exceed timeouts so runs of the
# same job can't overlap.
CAR_FETCH_TIMEOUT_SECONDS = 25 * 60
CAR_FETCH_COOLDOWN_MINUTES = 30
# Lines worth showing a caller; full logs stay in the server log
_SUMMARY_LINE = re.compile(r'(Fetched \d+|Stored \d+|Marked \d+|Liveness:|Homes run:|failed sources:)')


def _claim_fetch_slot(name, cooldown_minutes, stale_after_minutes=None):
    """Atomically take the fetch slot for `name` if its cooldown has passed.

    Kept in Postgres so the cooldown holds across autoscale instances and
    restarts. Returns the claimed start time, or None if still cooling down.
    A run that died without recording a result (e.g. its instance was shut
    down) stops holding the slot after `stale_after_minutes`. That only
    matters when it is shorter than the cooldown (today: homes only).
    """
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            """INSERT INTO fetch_locks (name, started_at)
               VALUES (%s, NOW() AT TIME ZONE 'UTC')
               ON CONFLICT (name) DO UPDATE SET started_at = EXCLUDED.started_at
               WHERE fetch_locks.started_at
                     < (NOW() AT TIME ZONE 'UTC') - make_interval(mins => %s)
                  OR (fetch_locks.started_at
                        < (NOW() AT TIME ZONE 'UTC') - make_interval(mins => %s)
                      -- no run has finished since this lock was taken (a
                      -- failed run moves its lock back but did finish)
                      AND NOT EXISTS (SELECT 1 FROM fetch_runs r
                                      WHERE r.name = fetch_locks.name
                                        AND r.finished_at >= fetch_locks.started_at))
               RETURNING started_at""",
            (name, cooldown_minutes, stale_after_minutes or cooldown_minutes),
        )
        row = cur.fetchone()
        return row["started_at"] if row else None


def _run_pipeline(args, timeout=480):
    """Run apartment_finder.main on this server; returns (ok, summary lines)."""
    project_root = Path(__file__).parent.parent.parent.parent
    result = subprocess.run(
        [sys.executable, '-m', 'apartment_finder.main', *args, '--no-email'],
        capture_output=True,
        text=True,
        timeout=timeout,
        cwd=str(project_root),
        env={**os.environ, 'PYTHONPATH': str(project_root / 'src') + ':' + os.environ.get('PYTHONPATH', '')}
    )
    output = (result.stdout or '') + (result.stderr or '')
    print(f"[fetch {' '.join(args)}] exit {result.returncode}\n{output[-5000:]}", flush=True)
    # Summaries only: raw output can carry tracebacks, paths and DB host details
    summary = [line.split('| ')[-1][:300] for line in output.splitlines() if _SUMMARY_LINE.search(line)]
    return result.returncode == 0, summary[-10:]


# Replit's proxy cuts requests at ~5 minutes, and a fetch can take 30. So
# fetch endpoints start the run in a background thread and answer at once;
# the run records its outcome in fetch_runs, readable via /api/fetch-status.
# Callers (GitHub Actions) poll that, which also keeps the instance awake.
APARTMENT_FETCH_TIMEOUT_SECONDS = 15 * 60
APARTMENT_FETCH_COOLDOWN_MINUTES = 20
# After a failed run, allow a retry this soon (instead of the full cooldown)
FETCH_RETRY_AFTER_FAILURE_MINUTES = 30


def _record_fetch_run(name, started_at, ok, summary, cooldown_minutes):
    with get_connection() as conn:
        conn.cursor().execute(
            """INSERT INTO fetch_runs (name, started_at, finished_at, ok, summary)
               VALUES (%s, %s, NOW() AT TIME ZONE 'UTC', %s, %s)""",
            (name, started_at, ok, '\n'.join(summary)[:2000]),
        )
        if not ok:
            # Free the slot early so a failed run can be retried soon
            conn.cursor().execute(
                """UPDATE fetch_locks
                   SET started_at = (NOW() AT TIME ZONE 'UTC') - make_interval(mins => %s)
                   WHERE name = %s AND started_at = %s""",
                (max(cooldown_minutes - FETCH_RETRY_AFTER_FAILURE_MINUTES, 0), name, started_at),
            )


def _fetch_worker(name, args, timeout, started_at, cooldown_minutes):
    try:
        ok, summary = _run_pipeline(args, timeout=timeout)
    except subprocess.TimeoutExpired as e:
        # Log what the run printed before it was killed, to see where it stalled
        partial = (e.stdout or b'') + (e.stderr or b'')
        if isinstance(partial, bytes):
            partial = partial.decode('utf-8', 'replace')
        print(f"[fetch {name}] timed out after {timeout}s; last output:\n{partial[-5000:]}", flush=True)
        ok, summary = False, [f'timed out after {timeout // 60} minutes']
    except Exception as e:
        print(f"[fetch {name}] error: {type(e).__name__}: {e}", flush=True)
        ok, summary = False, ['run failed; details are in the server log']
    try:
        _record_fetch_run(name, started_at, ok, summary, cooldown_minutes)
    except Exception as e:
        print(f"[fetch {name}] could not record result: {type(e).__name__}: {e}", flush=True)


def _start_fetch(name, args, cooldown_minutes, timeout=480):
    """Claim the cooldown slot and start the pipeline in the background."""
    try:
        started_at = _claim_fetch_slot(name, cooldown_minutes, stale_after_minutes=timeout // 60 + 10)
        if started_at is None:
            return jsonify({'success': False, 'error': f'{name} ran recently; try again later'}), 429
        try:
            threading.Thread(target=_fetch_worker, args=(name, args, timeout, started_at, cooldown_minutes),
                             name=f'fetch-{name}', daemon=True).start()
        except Exception:
            _record_fetch_run(name, started_at, False, ['could not start the run'], cooldown_minutes)
            raise
    except Exception as e:
        print(f"[fetch {name}] could not start: {type(e).__name__}: {e}", flush=True)
        return jsonify({'success': False, 'error': 'Could not start the fetch; details are in the server log'}), 500
    return jsonify({'success': True, 'started': True, 'job': name,
                    'started_at': started_at.isoformat(timespec='microseconds') + 'Z'}), 202


@app.route('/api/fetch-status')
def api_fetch_status():
    """Latest finished run for a fetch job, e.g. ?job=cars:dba. Also says
    whether a run started after that is still going (running: true)."""
    name = request.args.get('job', '')
    if not re.fullmatch(r'[a-z_]+:[a-z_]+', name):
        return jsonify({'error': 'job must look like cars:dba'}), 400
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute("""SELECT started_at, finished_at, ok, summary FROM fetch_runs
                       WHERE name = %s ORDER BY finished_at DESC LIMIT 1""", (name,))
        last = cur.fetchone()
        cur.execute("SELECT started_at FROM fetch_locks WHERE name = %s", (name,))
        lock = cur.fetchone()
    # finished_at, not started_at: a failed run moves its lock to finish time
    running = bool(lock and (not last or lock['started_at'] > last['finished_at'])
                   and lock['started_at'] > datetime.utcnow() - timedelta(hours=1))
    result = {'job': name, 'running': running, 'last': None}
    if last:
        result['last'] = {'started_at': last['started_at'].isoformat(timespec='microseconds') + 'Z',
                          'finished_at': last['finished_at'].isoformat(timespec='microseconds') + 'Z',
                          'ok': last['ok'], 'summary': (last['summary'] or '').split('\n')}
    return jsonify(result)


@app.route('/api/fetch-cars', methods=['POST'])
def api_fetch_cars():
    """Run the car pipeline for one source on this server (so it writes to
    the database the site reads). Body: {"source": "dba" | "findleasing"}."""
    source = (request.get_json(silent=True) or {}).get('source')
    if source not in CAR_SOURCES:
        return jsonify({'success': False, 'error': f"source must be one of {', '.join(CAR_SOURCES)}"}), 400
    return _start_fetch(f'cars:{source}', ['--cars', '--city', 'copenhagen', '--source', source],
                        cooldown_minutes=CAR_FETCH_COOLDOWN_MINUTES, timeout=CAR_FETCH_TIMEOUT_SECONDS)


# A full homes run is ~400 catalog pages plus 40 detail pages, 1.5 s apart,
# and took 33 min on 3 Oct 2026. So it gets a long timeout, and a cooldown
# longer than one run. A caller must allow for the long request too.
# Once a day at most: a full run is ~400 home.dk requests and the endpoint is public
HOME_FETCH_COOLDOWN_MINUTES = 20 * 60
HOME_FETCH_TIMEOUT_SECONDS = 3000


@app.route('/api/fetch-homes', methods=['POST'])
def api_fetch_homes():
    """Start the homes pipeline (home.dk, Copenhagen area) on this server."""
    return _start_fetch('homes:homedk', ['--homes', '--city', 'copenhagen', '--source', 'homedk'],
                        cooldown_minutes=HOME_FETCH_COOLDOWN_MINUTES, timeout=HOME_FETCH_TIMEOUT_SECONDS)

# Initialize database on startup
with app.app_context():
    _init_app_db()


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    print(f"Starting server at http://0.0.0.0:{port}")
    # Debug mode serves Werkzeug's interactive debugger on errors: never in
    # production (the Replit deployment runs this module directly)
    app.run(host='0.0.0.0', port=port, debug=os.environ.get('FLASK_DEBUG') == '1')
