#!/usr/bin/env python3
"""Generate a deterministic hybrid OTT dataset from a public Wikidata catalogue.

Public inputs are used only for content metadata. All account, profile, playback,
subscription, settlement, search, rating, ad and CDN records are generated test
data. The manifest records this distinction and hashes every produced source file.
"""
from __future__ import annotations

import argparse
import calendar
import copy
import csv
import hashlib
import json
import math
import random
import shutil
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Iterable

GENERATOR_VERSION = "1.0.0"
STATES = [
    ("Mumbai", "Maharashtra", "mum"),
    ("Pune", "Maharashtra", "pnq"),
    ("Delhi", "Delhi", "del"),
    ("Bengaluru", "Karnataka", "blr"),
    ("Hyderabad", "Telangana", "hyd"),
    ("Chennai", "Tamil Nadu", "maa"),
    ("Ahmedabad", "Gujarat", "amd"),
    ("Jaipur", "Rajasthan", "jai"),
    ("Kolkata", "West Bengal", "ccu"),
    ("Lucknow", "Uttar Pradesh", "lko"),
]
DEVICES = ["android", "ios", "web", "smart_tv"]
APP_VERSIONS = ["7.3.1", "7.4.0", "7.4.2", "8.0.0"]
PLANS = {"free": 0.0, "basic": 199.0, "premium": 399.0}
GENRES_FALLBACK = ["Drama", "Comedy", "Action", "Thriller", "Documentary"]
SEARCH_TERMS = ["new releases", "popular", "family", "crime", "romance", "sports", "comedy"]


def write_jsonl(path: Path, rows: Iterable[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
            count += 1
    return count


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def iso(value: datetime) -> str:
    # The simulated event clock is UTC. Use a portable ISO offset form that
    # datetime.fromisoformat accepts across supported Python 3.10+ runtimes.
    return value.isoformat(timespec="seconds") + "+00:00"


def month_starts(start: date, end: date) -> list[date]:
    cursor = date(start.year, start.month, 1)
    values = []
    while cursor <= end:
        values.append(cursor)
        cursor = date(cursor.year + (cursor.month == 12), 1 if cursor.month == 12 else cursor.month + 1, 1)
    return values


def load_public_catalog(path: Path) -> tuple[dict, list[dict]]:
    if not path.is_file():
        raise FileNotFoundError(
            f"Public catalogue not found: {path}. Run scripts/fetch_wikidata_catalog.py first."
        )
    payload = json.loads(path.read_text(encoding="utf-8"))
    if payload.get("license") != "CC0-1.0":
        raise ValueError("Catalogue source must declare the expected CC0-1.0 licence.")
    rows = payload.get("records")
    if not isinstance(rows, list) or len(rows) < 10:
        raise ValueError("Catalogue must contain at least 10 normalized public records.")

    unique = {}
    for row in rows:
        qid = str(row.get("wikidata_qid", "")).strip()
        title = str(row.get("title", "")).strip()
        release = str(row.get("release_date", "")).strip()
        if qid and title and release:
            unique.setdefault(qid, row)
    records = list(unique.values())
    if len(records) < 10:
        raise ValueError("Catalogue contains fewer than 10 usable, unique Wikidata titles.")
    return payload, records


def build_catalog(records: list[dict], rng: random.Random) -> list[dict]:
    partners = [f"PARTNER-{number:02d}" for number in range(1, 9)]
    age_ratings = ["U", "7+", "13+", "16+", "18+"]
    is_public = any(str(row.get("wikidata_qid", "")).strip() for row in records)
    ordered = sorted(
        records,
        key=lambda row: (
            row.get("release_date", ""),
            row.get("wikidata_qid") or row.get("synthetic_catalogue_id", ""),
        ),
        reverse=True,
    )
    catalog = []
    for index, record in enumerate(ordered, start=1):
        runtime_minutes = record.get("runtime_minutes")
        try:
            duration = int(float(runtime_minutes) * 60) if runtime_minutes else 0
        except (TypeError, ValueError):
            duration = 0
        if not 900 <= duration <= 24000:
            duration = rng.randint(75, 150) * 60

        genres = [x for x in record.get("genres", []) if x]
        languages = [x for x in record.get("original_languages", []) if x]
        row = {
            "content_id": f"CNT{index:05d}",
            "title": record["title"],
            "type": "movie",
            "languages": languages or ["Unknown"],
            "genres": genres or ["Unclassified"],
            "cast": [],
            "release_date": record["release_date"],
            "age_rating": rng.choice(age_ratings),
            "partner_id": rng.choice(partners),
            "tier": rng.choices(["free", "premium"], weights=[35, 65], k=1)[0],
            "duration_sec": duration,
            "seasons": [],
            "synthetic_fields": (
                ["partner_id", "tier", "age_rating"]
                if is_public
                else ["title", "release_date", "genres", "languages", "runtime_minutes",
                      "partner_id", "tier", "age_rating"]
            ),
            "synthetic_change_reasons": [],
            "duration_fallback_synthetic": duration if not runtime_minutes else None,
            "provenance": (
                "public_external+synthetic_derived" if is_public else "synthetic_generated"
            ),
        }
        if is_public:
            row.update({
                "wikidata_qid": record["wikidata_qid"],
                "wikipedia_title": record.get("wikipedia_title"),
                "source_url": record.get("source_url"),
                "external_source": "Wikidata",
                "external_license": "CC0-1.0",
            })
        else:
            row["synthetic_catalogue_id"] = record.get("synthetic_catalogue_id")
        catalog.append(row)
    return catalog





def build_synthetic_catalog(size: int, rng: random.Random) -> list[dict]:
    """Create a deterministic catalogue without external IDs or licensing claims."""
    genres = [
        ["Drama", "Romance"], ["Action", "Thriller"], ["Comedy", "Family"],
        ["Crime", "Drama"], ["Documentary"], ["Science Fiction", "Adventure"],
        ["Sports", "Biography"], ["Mystery", "Thriller"], ["Animation", "Family"],
    ]
    languages = ["Hindi", "English", "Tamil", "Telugu", "Bengali", "Marathi", "Malayalam"]
    records = []
    for number in range(1, size + 1):
        genre_set = genres[(number - 1) % len(genres)]
        year = 2012 + (number % 15)
        month = 1 + (number * 7 % 12)
        day = 1 + (number * 11 % 27)
        records.append({
            "synthetic_catalogue_id": f"SYN-CAT-{number:06d}",
            "title": f"StreamBharat {genre_set[0]} Original {number:05d}",
            "release_date": date(year, month, day).isoformat(),
            "runtime_minutes": 75 + ((number * 17) % 91),
            "genres": genre_set,
            "original_languages": [languages[(number - 1) % len(languages)]],
        })
    rng.shuffle(records)
    return records


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def directory_bytes(root: Path) -> int:
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


class JsonlChunkWriter:
    """Write sorted, bounded-size JSONL chunks partitioned by arrival date."""
    def __init__(self, folder: Path, chunk_rows: int):
        self.folder = folder
        self.chunk_rows = chunk_rows
        self.buffers: dict[str, list[dict]] = defaultdict(list)
        self.parts: Counter = Counter()
        self.rows_written = 0
        self.bytes_written = 0
        self.partitions: set[str] = set()

    def write(self, partition: str, row: dict) -> None:
        self.partitions.add(partition)
        buffer = self.buffers[partition]
        buffer.append(row)
        if len(buffer) >= self.chunk_rows:
            self.flush(partition)

    def flush(self, partition: str) -> None:
        rows = self.buffers.get(partition)
        if not rows:
            return
        rows.sort(key=lambda row: (row["server_ts"], row["event_id"]))
        self.parts[partition] += 1
        path = self.folder / (
            f"playback_{partition}_part{self.parts[partition]:05d}.jsonl"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="\n") as handle:
            for row in rows:
                line = json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n"
                handle.write(line)
                self.bytes_written += len(line.encode("utf-8"))
        self.rows_written += len(rows)
        rows.clear()

    def flush_all(self) -> None:
        for partition in list(self.buffers):
            self.flush(partition)


class TextChunkWriter:
    """Write provider-specific CDN log chunks without retaining full monthly logs."""
    def __init__(self, folder: Path, prefix: str, extension: str, chunk_rows: int):
        self.folder = folder
        self.prefix = prefix
        self.extension = extension
        self.chunk_rows = chunk_rows
        self.buffers: dict[str, list[tuple[str, str]]] = defaultdict(list)
        self.parts: Counter = Counter()
        self.rows_written = 0
        self.bytes_written = 0
        self.partitions: set[str] = set()

    def write(self, partition: str, sort_key: str, line: str) -> None:
        self.partitions.add(partition)
        buffer = self.buffers[partition]
        buffer.append((sort_key, line))
        if len(buffer) >= self.chunk_rows:
            self.flush(partition)

    def flush(self, partition: str) -> None:
        rows = self.buffers.get(partition)
        if not rows:
            return
        rows.sort(key=lambda item: item[0])
        self.parts[partition] += 1
        path = self.folder / (
            f"{self.prefix}{partition}_part{self.parts[partition]:05d}.{self.extension}"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = "".join(line + "\n" for _, line in rows)
        path.write_text(payload, encoding="utf-8", newline="\n")
        self.bytes_written += len(payload.encode("utf-8"))
        self.rows_written += len(rows)
        rows.clear()

    def flush_all(self) -> None:
        for partition in list(self.buffers):
            self.flush(partition)


def build_playback_sampling_weights(
    catalog: list[dict],
    pageviews_path: Path | None = None,
    business_start_date: date | None = None,
) -> tuple[list[float], dict | None]:
    """Use public article attention only as a prior for synthetic title sampling.

    Pageviews are not playback or demand records. The resulting playback
    events remain synthetic; this only makes the simulated title mix respond
    to an explicitly documented external-interest signal.
    """
    if pageviews_path is None:
        return [1.0] * len(catalog), None
    if not pageviews_path.is_file():
        raise FileNotFoundError(f"Pageview snapshot not found: {pageviews_path}")

    totals: Counter = Counter()
    row_count = 0
    observed_dates: list[date] = []
    with pageviews_path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
                qid = str(row["wikidata_qid"]).strip()
                views = int(row["pageviews"])
                pageview_date = date.fromisoformat(str(row["date"]))
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                raise ValueError(
                    f"{pageviews_path}:{line_number}: invalid pageview record: {exc}"
                ) from exc
            if not qid or views < 0:
                raise ValueError(
                    f"{pageviews_path}:{line_number}: QID is required and pageviews must be non-negative"
                )
            if business_start_date is not None and pageview_date >= business_start_date:
                raise ValueError(
                    f"{pageviews_path}:{line_number}: pageview date {pageview_date} "
                    f"must be earlier than simulation start {business_start_date}"
                )
            observed_dates.append(pageview_date)
            if row.get("license") != "CC0-1.0":
                raise ValueError(
                    f"{pageviews_path}:{line_number}: pageview row must declare CC0-1.0"
                )
            totals[qid] += views
            row_count += 1

    weights = [
        1.0 + math.log1p(totals.get(str(item.get("wikidata_qid")), 0))
        for item in catalog
    ]
    matched_qids = {
        str(item.get("wikidata_qid"))
        for item in catalog
        if str(item.get("wikidata_qid")) in totals
    }
    metadata = {
        "file_name": pageviews_path.name,
        "sha256": hashlib.sha256(pageviews_path.read_bytes()).hexdigest(),
        "license": "CC0-1.0",
        "row_count": row_count,
        "period_start": min(observed_dates).isoformat() if observed_dates else None,
        "period_end": max(observed_dates).isoformat() if observed_dates else None,
        "sampling_cutoff_date": business_start_date.isoformat() if business_start_date else None,
        "matched_catalogue_titles": len(matched_qids),
        "weight_formula": "1 + ln(1 + total_daily_wikipedia_pageviews_by_wikidata_qid)",
        "semantics": (
            "Wikipedia article pageviews are an external-interest prior for selecting "
            "synthetic playback titles; generated playback events remain synthetic."
        ),
    }
    return weights, metadata

def generate(args: argparse.Namespace) -> dict:
    rng = random.Random(args.seed)
    start = date.fromisoformat(args.start_date)
    end = start + timedelta(days=args.days - 1)
    catalog_mode = getattr(args, "catalog_mode", "public")
    public_payload = None
    public_records: list[dict] = []
    pageviews_path = Path(args.pageviews) if getattr(args, "pageviews", None) else None

    if catalog_mode == "synthetic":
        if pageviews_path is not None:
            raise ValueError("Wikimedia pageviews require --catalog-mode wikidata; synthetic-only runs do not use external signals.")
        public_records = build_synthetic_catalog(args.catalog_size, rng)
        playback_weights = [1.0] * len(public_records)
        pageviews_input = None
    elif catalog_mode == "wikidata":
        public_payload, public_records = load_public_catalog(Path(args.catalog))
        pageviews_path = Path(args.pageviews) if getattr(args, "pageviews", None) else None
        pageviews_input = None
    else:
        raise ValueError("catalog_mode must be 'synthetic' or 'wikidata'.")

    catalog = build_catalog(public_records[: args.catalog_size], rng)
    if len(catalog) < 10:
        raise ValueError("The selected catalogue slice must contain at least 10 titles.")
    if catalog_mode == "wikidata":
        playback_weights, pageviews_input = build_playback_sampling_weights(
            catalog, pageviews_path, start
        )

    target = Path(args.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() and any(target.iterdir()) and not args.overwrite:
        raise FileExistsError(
            f"Output directory is not empty: {target}. Choose another path or pass --overwrite."
        )
    staging = target.with_name(target.name + ".staging")
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)

    content_by_id = {row["content_id"]: row for row in catalog}
    content_ids = list(content_by_id)
    counts: Counter = Counter()
    event_counter = 0
    player_by_arrival: dict[date, list[dict]] = defaultdict(list)
    akash_by_month: dict[str, list[str]] = defaultdict(list)
    nimbus_by_month: dict[str, list[str]] = defaultdict(list)
    state_names = sorted({state for _, state, _ in STATES})
    partner_ids = [f"PARTNER-{number:02d}" for number in range(1, 9)]

    # Each source-domain output remains in its original format and path.
    snapshot_dates = month_starts(start, end)
    current_snapshot = copy.deepcopy(catalog)
    for snapshot_index, snapshot_date in enumerate(snapshot_dates):
        # Wikidata contributes one current public metadata snapshot. Subsequent
        # monthly snapshots preserve those facts but simulate a small number of
        # commercial partner/tier changes for SCD2 exercises. Changes persist
        # into later months until another generated change occurs.
        if snapshot_index > 0:
            for title in current_snapshot:
                changes = []
                if rng.random() < 0.025:
                    alternatives = [
                        partner for partner in partner_ids
                        if partner != title["partner_id"]
                    ]
                    title["partner_id"] = rng.choice(alternatives)
                    changes.append("synthetic_partner_assignment_change")
                if rng.random() < 0.015:
                    title["tier"] = "free" if title["tier"] == "premium" else "premium"
                    changes.append("synthetic_tier_change")
                title["synthetic_change_reasons"] = changes
        snapshot = copy.deepcopy(current_snapshot)
        snapshot_name = f"catalog_{snapshot_date:%Y-%m-%d}.json"
        write_json(staging / "content" / snapshot_name, snapshot)
        counts["catalogue_snapshots"] += 1

    partner_rows = [
        {
            "partner_id": partner_id,
            "name": f"Independent Content Partner {number:02d}",
            "revenue_share_pct": f"{rng.uniform(18, 42):.2f}",
            "minimum_guarantee_inr_per_quarter": f"{rng.randrange(50000, 250001, 5000):.2f}",
        }
        for number, partner_id in enumerate(partner_ids, start=1)
    ]
    write_csv(
        staging / "reference" / "content_partners.csv",
        partner_rows,
        ["partner_id", "name", "revenue_share_pct", "minimum_guarantee_inr_per_quarter"],
    )
    edges = []
    for city, state, code in STATES:
        edges.extend(
            [
                {"edge": f"edge-{code}-01", "pop_code": f"POP_{code.upper()}-01", "region": state},
            ]
        )
    write_csv(staging / "reference" / "cdn_edges.csv", edges, ["edge", "pop_code", "region"])
    write_csv(
        staging / "reference" / "cdn_rates.csv",
        [
            {"cdn": cdn, "region": state, "rate_inr_per_gb": f"{rate:.2f}"}
            for cdn, rate in [("AkashCDN", 1.25), ("NimbusEdge", 1.10)]
            for state in state_names
        ],
        ["cdn", "region", "rate_inr_per_gb"],
    )
    all_genres = sorted({genre for row in catalog for genre in row["genres"]})
    write_csv(
        staging / "reference" / "genre_mapping.csv",
        [{"raw_genre": genre, "standard_genre": genre} for genre in all_genres],
        ["raw_genre", "standard_genre"],
    )
    write_csv(
        staging / "reference" / "city_state.csv",
        [{"city": city, "state": state} for city, state, _ in STATES],
        ["city", "state"],
    )
    write_csv(
        staging / "reference" / "plans.csv",
        [
            {"plan": plan, "price_inr_per_month": price, "max_screens": 1 if plan == "basic" else 4}
            for plan, price in PLANS.items()
        ],
        ["plan", "price_inr_per_month", "max_screens"],
    )
    write_csv(
        staging / "reference" / "published_metrics.csv",
        [],
        ["month", "metric", "value", "published_ts", "provenance"],
    )

    licence_rows = []
    for content_id in content_ids:
        for state in state_names:
            licence_rows.append(
                {
                    "content_id": content_id,
                    "region": state,
                    "licence_start": "2025-01-01",
                    "licence_end": "2027-12-31",
                }
            )
    counts["licences"] = write_csv(
        staging / "content" / "licences.csv",
        licence_rows,
        ["content_id", "region", "licence_start", "licence_end"],
    )

    user_rows = []
    profile_rows = []
    profiles_by_user: dict[str, list[dict]] = {}
    plans_by_user: dict[str, str] = {}
    state_by_user: dict[str, tuple[str, str, str]] = {}
    signup_by_user: dict[str, datetime] = {}
    for number in range(1, args.users + 1):
        user_id = f"U{number:06d}"
        location = rng.choice(STATES)
        city, state, _ = location
        signup = datetime.combine(start - timedelta(days=rng.randint(1, 180)), time(9, 0))
        plan = rng.choices(["basic", "premium", "free"], weights=[25, 45, 30], k=1)[0]
        user_rows.append(
            {
                "user_id": user_id,
                "signup_ts": iso(signup),
                "city": city,
                "state": state,
                "age_band": rng.choice(["18-24", "25-34", "35-44", "45-54", "55+"]),
                "acquisition_channel": rng.choice(["organic", "referral", "paid_search", "social", "partner"]),
                "provenance": "synthetic_generated",
            }
        )
        profile_count = 1 + int(rng.random() < 0.35)
        profile_list = []
        for profile_no in range(1, profile_count + 1):
            profile = {
                "profile_id": f"{user_id}-P{profile_no}",
                "user_id": user_id,
                "is_kids": profile_no > 1 and rng.random() < 0.55,
                "provenance": "synthetic_generated",
            }
            profile_rows.append(profile)
            profile_list.append(profile)
        profiles_by_user[user_id] = profile_list
        plans_by_user[user_id] = plan
        state_by_user[user_id] = location
        signup_by_user[user_id] = signup
    counts["users"] = write_jsonl(staging / "app" / "users.json", user_rows)
    counts["profiles"] = write_jsonl(staging / "app" / "profiles.json", profile_rows)

    campaign_rows = [
        {
            "campaign_id": f"CMP{number:04d}",
            "advertiser": f"Advertiser {number:02d}",
            "budget_inr": f"{rng.randrange(50000, 500001, 5000):.2f}",
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "daily_frequency_cap": rng.choice([2, 3, 4, 5]),
            "target_genres": "ALL" if number % 4 == 0 else "|".join(rng.sample(all_genres, min(2, len(all_genres)))),
            "cpm_inr": f"{rng.uniform(60, 240):.2f}",
        }
        for number in range(1, 13)
    ]
    counts["campaigns"] = write_csv(
        staging / "ads" / "ad_campaigns.csv",
        campaign_rows,
        ["campaign_id", "advertiser", "budget_inr", "start_date", "end_date", "daily_frequency_cap", "target_genres", "cpm_inr"],
    )

    subscription_rows = []
    settlement_rows = []
    search_rows = []
    rating_rows = []
    break_rows = []
    impression_rows = []
    session_count = 0
    cdn_request_count = 0
    device_offsets: dict[str, int] = {}

    for user_no in range(1, args.users + 1):
        user_id = f"U{user_no:06d}"
        plan = plans_by_user[user_id]
        user_profiles = profiles_by_user[user_id]
        charge_price = PLANS.get(plan, 0.0)
        gateway = rng.choice(["razorpay", "cashfree", "payu"])
        if plan == "free":
            subscription_at = datetime.combine(
                start + timedelta(days=rng.randrange(args.days)), time(8, 0)
            )
            subscription_rows.append(
                {
                    "event_id": f"SUB-{user_id}-FREE",
                    "user_id": user_id,
                    "event_type": "activate",
                    "plan": "free",
                    "price": "",
                    "event_ts": iso(subscription_at),
                    "gateway": "",
                    "provenance": "synthetic_generated",
                }
            )
        else:
            subscription_at = datetime.combine(start + timedelta(days=rng.randrange(args.days)), time(8, 0))
            initial_kind = "trial_start" if rng.random() < 0.12 else "subscribe"
            subscription_rows.append(
                {
                    "event_id": f"SUB-{user_id}-INIT",
                    "user_id": user_id,
                    "event_type": initial_kind,
                    "plan": plan if plan != "free" else "basic",
                    "price": "" if initial_kind == "trial_start" or plan == "free" else f"{charge_price:.2f}",
                    "event_ts": iso(subscription_at),
                    "gateway": gateway,
                    "provenance": "synthetic_generated",
                }
            )
            if initial_kind == "subscribe" and plan != "free":
                settlement_rows.append(
                    {
                        "gateway": gateway,
                        "user_id": user_id,
                        "charge_id": f"CHG-{user_id}-001",
                        "settlement_id": f"SET-{user_id}-001",
                        "amount_inr": f"{charge_price:.2f}",
                        "settled_ts": iso(subscription_at + timedelta(minutes=rng.randint(1, 20))),
                        "event_type": "subscribe",
                        "status": "success",
                    }
                )
    
            # A trial start is not a paid subscription. Until a conversion
            # event exists, do not fabricate renewals for trial-only accounts.
            cycles = max(0, (args.days - 1) // 30) if initial_kind == "subscribe" else 0
            if cycles:
                for cycle in range(1, cycles + 1):
                    renewal_at = subscription_at + timedelta(days=30 * cycle)
                    if renewal_at.date() > end:
                        continue
                    failed = rng.random() < 0.08
                    if failed:
                        subscription_rows.append(
                            {
                                "event_id": f"SUB-{user_id}-{cycle + 1:03d}-FAIL",
                                "user_id": user_id,
                                "event_type": "payment_failed",
                                "plan": plan,
                                "price": f"{charge_price:.2f}",
                                "event_ts": iso(renewal_at),
                                "gateway": gateway,
                                "provenance": "synthetic_generated",
                            }
                        )
                        if rng.random() < 0.75 and (renewal_at + timedelta(days=2)).date() <= end:
                            recovered = renewal_at + timedelta(days=2)
                            subscription_rows.append(
                                {
                                    "event_id": f"SUB-{user_id}-{cycle + 1:03d}-REC",
                                    "user_id": user_id,
                                    "event_type": "renew",
                                    "plan": plan,
                                    "price": f"{charge_price:.2f}",
                                    "event_ts": iso(recovered),
                                    "gateway": gateway,
                                    "provenance": "synthetic_generated",
                                }
                            )
                            settlement_rows.append(
                                {
                                    "gateway": gateway,
                                    "user_id": user_id,
                                    "charge_id": f"CHG-{user_id}-{cycle + 1:03d}",
                                    "settlement_id": f"SET-{user_id}-{cycle + 1:03d}",
                                    "amount_inr": f"{charge_price:.2f}",
                                    "settled_ts": iso(recovered + timedelta(minutes=5)),
                                    "event_type": "renew",
                                    "status": "success",
                                }
                            )
                    else:
                        subscription_rows.append(
                            {
                                "event_id": f"SUB-{user_id}-{cycle + 1:03d}-REN",
                                "user_id": user_id,
                                "event_type": "renew",
                                "plan": plan,
                                "price": f"{charge_price:.2f}",
                                "event_ts": iso(renewal_at),
                                "gateway": gateway,
                                "provenance": "synthetic_generated",
                            }
                        )
                        settlement_rows.append(
                            {
                                "gateway": gateway,
                                "user_id": user_id,
                                "charge_id": f"CHG-{user_id}-{cycle + 1:03d}",
                                "settlement_id": f"SET-{user_id}-{cycle + 1:03d}",
                                "amount_inr": f"{charge_price:.2f}",
                                "settled_ts": iso(renewal_at + timedelta(minutes=5)),
                                "event_type": "renew",
                                "status": "success",
                            }
                        )
    
    
        # Each user produces 1–3 searches and each profile may provide 1–3 ratings.
        for search_no in range(rng.randint(1, 3)):
            query_time = datetime.combine(
                start + timedelta(days=rng.randrange(args.days)),
                time(rng.randrange(7, 24), rng.randrange(60)),
            )
            selected_content = rng.choice(catalog)
            genre = rng.choice(selected_content["genres"])
            results_count = rng.choice([0, 0, 2, 4, 6, 10])
            clicked_content_id = (
                selected_content["content_id"]
                if results_count > 0 and rng.random() < 0.42
                else ""
            )
            search_rows.append(
                {
                    "search_id": f"SRCH-{user_id}-{search_no + 1}",
                    "profile_id": rng.choice(user_profiles)["profile_id"],
                    "query_text": genre if rng.random() < 0.7 else rng.choice(SEARCH_TERMS),
                    "results_count": results_count,
                    "clicked_content_id": clicked_content_id,
                    "ts": iso(query_time),
                    "provenance": "synthetic_generated",
                }
            )

        for profile in user_profiles:
            rating_content_ids = rng.sample(
                content_ids, k=min(len(content_ids), rng.randint(1, 3))
            )
            for content_id in rating_content_ids:
                rating_time = datetime.combine(
                    start + timedelta(days=rng.randrange(args.days)),
                    time(rng.randrange(8, 24), rng.randrange(60)),
                )
                rating_rows.append(
                    {
                        "profile_id": profile["profile_id"],
                        "content_id": content_id,
                        "rating": rng.randint(1, 5),
                        "ts": iso(rating_time),
                        "provenance": "synthetic_generated",
                    }
                )

    counts["subscriptions"] = write_jsonl(
        staging / "billing" / "subscription_events.json", subscription_rows
    )
    counts["settlements"] = write_csv(
        staging / "billing" / "gateway_settlements.csv",
        settlement_rows,
        ["gateway", "user_id", "charge_id", "settlement_id", "amount_inr", "settled_ts", "event_type", "status"],
    )
    counts["search"] = write_jsonl(staging / "search" / "search_logs.json", search_rows)
    counts["ratings"] = write_jsonl(staging / "app" / "ratings.json", rating_rows)

    # Generate arrival-time playback and related ad/CDN records.
    for day_index in range(args.days):
        event_day = start + timedelta(days=day_index)
        for user_no in range(1, args.users + 1):
            user_id = f"U{user_no:06d}"
            session_total = rng.choices([0, 1, 2], weights=[15, 75, 10], k=1)[0]
            for session_no in range(session_total):
                session_count += 1
                profile = rng.choice(profiles_by_user[user_id])
                content = rng.choices(catalog, weights=playback_weights, k=1)[0]
                city, state, edge_code = state_by_user[user_id]
                start_at = datetime.combine(
                    event_day,
                    time(rng.randrange(6, 23), rng.randrange(60), rng.randrange(60)),
                )
                if rng.random() < 0.12:
                    duration = rng.randint(
                        max(1, int(content["duration_sec"] * 0.85)),
                        content["duration_sec"],
                    )
                else:
                    duration = min(content["duration_sec"], rng.randint(8, 45) * 60)
                offline = rng.random() < 0.025
                download_id = f"DL-{user_id}-{day_index:03d}-{session_no:02d}" if offline else None
                device_id = f"DV-{user_id}-{profile['profile_id'].split('-')[-1]}"
                device_offsets.setdefault(device_id, rng.randint(-900, 900))
                client_offset = device_offsets[device_id]
                app_version = rng.choice(APP_VERSIONS)
                device_type = rng.choice(DEVICES)
                actual_positions = [0] + list(range(300, duration, 300))
                final_event = "complete" if duration >= content["duration_sec"] * 0.85 else "stop"
                session_events = [("start", 0)]
                session_events.extend(("heartbeat", position) for position in actual_positions[1:])
                session_events.append((final_event, duration))
                # Offline sessions are uploaded as a coherent batch. All events
                # share one arrival delay; online events get small network jitter.
                offline_upload_delay = timedelta(days=rng.randint(1, 3)) if offline else None

                for event_no, (event_type, position) in enumerate(session_events):
                    actual_time = start_at + timedelta(seconds=position)
                    delay = offline_upload_delay if offline else timedelta(seconds=rng.randint(2, 30))
                    server_time = actual_time + delay
                    event_counter += 1
                    event = {
                        "event_id": f"EVT{event_counter:012d}",
                        "user_id": user_id,
                        "profile_id": profile["profile_id"],
                        "device_id": device_id,
                        "content_id": content["content_id"],
                        "event_type": event_type,
                        "position_sec": position,
                        "client_ts": iso(actual_time + timedelta(seconds=client_offset)),
                        "server_ts": iso(server_time),
                        "ip_city": city,
                        "device_type": device_type,
                        "app_version": app_version,
                        "download_id": download_id,
                        "provenance": "synthetic_generated",
                    }
                    player_by_arrival[server_time.date()].append(event)

                    if event_type in ("start", "heartbeat"):
                        status = rng.choices([200, 206, 403, 503], weights=[94, 3, 2, 1], k=1)[0]
                        bytes_sent = rng.randint(4_000_000, 28_000_000)
                        segment = f"seg_{event_counter % 10000:05d}"
                        quality = rng.choice(["360p", "480p", "720p", "1080p"])
                        user_agent = f"StreamBharat-{device_type}/{app_version}"
                        client_hash = hashlib.sha256(user_id.encode()).hexdigest()[:8]
                        request_month = f"{server_time:%Y-%m}"
                        if rng.random() < 0.5:
                            akash_by_month[request_month].append(
                                f'{server_time:%Y-%m-%dT%H:%M:%SZ} edge-{edge_code}-01 {client_hash} '
                                f'"GET /v/{content["content_id"]}/{quality}/{segment}.ts HTTP/2" '
                                f'{status} {bytes_sent} "{user_agent}"'
                            )
                        else:
                            pop = f"POP_{edge_code.upper()}-01"
                            epoch = calendar.timegm(server_time.timetuple())
                            nimbus_by_month[request_month].append(
                                f"{epoch}\t{pop}\t{client_hash}\tvod/{content['content_id']}/{quality}/{segment}\t"
                                f"{status}\t{bytes_sent}\t{user_agent}"
                            )
                        cdn_request_count += 1

                if plans_by_user[user_id] == "free":
                    filled = int(rng.random() < 0.78)
                    impression_id = f"IMP-{user_id}-{day_index:03d}-{session_no:02d}" if filled else ""
                    break_id = f"BRK-{user_id}-{day_index:03d}-{session_no:02d}"
                    break_time = start_at + timedelta(minutes=min(15, max(1, duration // 120)))
                    break_rows.append(
                        {
                            "break_id": break_id,
                            "user_id": user_id,
                            "profile_id": profile["profile_id"],
                            "content_id": content["content_id"],
                            "break_ts": iso(break_time),
                            "filled": int(filled),
                            "impression_id": impression_id,
                        }
                    )
                    if filled:
                        campaign = rng.choice(campaign_rows)
                        impression_rows.append(
                            {
                                "impression_id": impression_id,
                                "user_id": user_id,
                                "profile_id": profile["profile_id"],
                                "content_id": content["content_id"],
                                "campaign_id": campaign["campaign_id"],
                                "ad_break_ts": iso(break_time),
                                "duration_sec": rng.choice([10, 15, 20, 30]),
                                "completed": int(rng.random() < 0.9),
                                "cpm_inr": campaign["cpm_inr"],
                            }
                        )

    for arrival_day, rows in sorted(player_by_arrival.items()):
        rows.sort(key=lambda row: (row["server_ts"], row["event_id"]))
        name = f"playback_{arrival_day.isoformat()}.json"
        counts["playback_events"] += write_jsonl(staging / "player" / name, rows)

    counts["ad_breaks"] = write_csv(
        staging / "ads" / "ad_breaks.csv",
        break_rows,
        ["break_id", "user_id", "profile_id", "content_id", "break_ts", "filled", "impression_id"],
    )
    counts["ad_impressions"] = write_csv(
        staging / "ads" / "ad_impressions.csv",
        impression_rows,
        ["impression_id", "user_id", "profile_id", "content_id", "campaign_id", "ad_break_ts", "duration_sec", "completed", "cpm_inr"],
    )

    for month, lines in sorted(akash_by_month.items()):
        path = staging / "cdn" / f"akashcdn_{month}.log"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    for month, lines in sorted(nimbus_by_month.items()):
        path = staging / "cdn" / f"nimbusedge_{month}.tsv"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    counts["cdn_requests"] = cdn_request_count

    scale_metrics = None
    target_gib = float(getattr(args, "target_gib", 0.0) or 0.0)
    if target_gib > 0:
        target_bytes = int(target_gib * (1024 ** 3))
        chunk_rows = max(1000, int(getattr(args, "chunk_rows", 25000)))
        sessions_per_batch = max(100, int(getattr(args, "scale_sessions_per_batch", 5000)))
        source_bytes = directory_bytes(staging)
        initial_bytes = source_bytes
        chunk_rows_writer = JsonlChunkWriter(staging / "player", chunk_rows)
        akash_writer = TextChunkWriter(staging / "cdn", "akashcdn_", ".log", chunk_rows)
        nimbus_writer = TextChunkWriter(staging / "cdn", "nimbusedge_", ".tsv", chunk_rows)
        scale_sessions = 0
        scale_event_sequence = 0
        batch_number = 0

        # Each batch is bounded to one arrival-date partition. The factory
        # flushes it before checking the target, so memory use is independent
        # of the requested dataset size.
        while source_bytes < target_bytes:
            batch_day = start + timedelta(days=batch_number % args.days)
            for _ in range(sessions_per_batch):
                user_no = rng.randint(1, args.users)
                user_id = f"U{user_no:06d}"
                profile = rng.choice(profiles_by_user[user_id])
                content = rng.choice(catalog)
                city, state, edge_code = state_by_user[user_id]
                start_at = datetime.combine(
                    batch_day,
                    time(rng.randrange(6, 23), rng.randrange(60), rng.randrange(60)),
                )
                duration = min(content["duration_sec"], rng.randint(8, 45) * 60)
                device_id = f"DV-{user_id}-{profile['profile_id'].split('-')[-1]}"
                device_type = rng.choice(DEVICES)
                app_version = rng.choice(APP_VERSIONS)
                client_offset = rng.randint(-900, 900)
                final_event = "complete" if duration >= content["duration_sec"] * 0.85 else "stop"
                session_events = [
                    ("start", 0),
                    ("heartbeat", max(1, duration // 2)),
                    (final_event, duration),
                ]
                client_hash = hashlib.sha256(user_id.encode()).hexdigest()[:8]

                for event_type, position in session_events:
                    actual_time = start_at + timedelta(seconds=position)
                    server_time = actual_time + timedelta(seconds=rng.randint(2, 30))
                    scale_event_sequence += 1
                    event = {
                        "event_id": f"EVTSCALE{scale_event_sequence:014d}",
                        "user_id": user_id,
                        "profile_id": profile["profile_id"],
                        "device_id": device_id,
                        "content_id": content["content_id"],
                        "event_type": event_type,
                        "position_sec": position,
                        "client_ts": iso(actual_time + timedelta(seconds=client_offset)),
                        "server_ts": iso(server_time),
                        "ip_city": city,
                        "device_type": device_type,
                        "app_version": app_version,
                        "download_id": None,
                        "provenance": "synthetic_generated",
                    }
                    chunk_rows_writer.write(server_time.date().isoformat(), event)

                    if event_type in ("start", "heartbeat"):
                        status = rng.choices([200, 206, 403, 503], weights=[94, 3, 2, 1], k=1)[0]
                        bytes_sent = rng.randint(4_000_000, 28_000_000)
                        segment = f"seg_scale_{scale_event_sequence:014d}"
                        quality = rng.choice(["360p", "480p", "720p", "1080p"])
                        user_agent = f"StreamBharat-{device_type}/{app_version}"
                        month = f"{server_time:%Y-%m}"
                        if rng.random() < 0.5:
                            line = (
                                f'{server_time:%Y-%m-%dT%H:%M:%SZ} edge-{edge_code}-01 '
                                f'{client_hash} "GET /v/{content["content_id"]}/{quality}/{segment}.ts HTTP/2" '
                                f'{status} {bytes_sent} "{user_agent}"'
                            )
                            akash_writer.write(month, server_time.isoformat(), line)
                        else:
                            pop = f"POP_{edge_code.upper()}-01"
                            epoch = calendar.timegm(server_time.timetuple())
                            line = (
                                f"{epoch}\t{pop}\t{client_hash}\tvod/{content['content_id']}/"
                                f"{quality}/{segment}\t{status}\t{bytes_sent}\t{user_agent}"
                            )
                            nimbus_writer.write(month, f"{epoch:014d}", line)

                scale_sessions += 1

            chunk_rows_writer.flush_all()
            akash_writer.flush_all()
            nimbus_writer.flush_all()
            batch_bytes = (
                chunk_rows_writer.bytes_written
                + akash_writer.bytes_written
                + nimbus_writer.bytes_written
                - (source_bytes - initial_bytes)
            )
            # Writer counters are cumulative. The files just flushed are
            # exactly the new bytes written since the previous batch.
            source_bytes = directory_bytes(staging)
            batch_number += 1

        counts["playback_events"] += chunk_rows_writer.rows_written
        counts["cdn_requests"] += akash_writer.rows_written + nimbus_writer.rows_written
        arrival_days = set(player_by_arrival) | {
            date.fromisoformat(value) for value in chunk_rows_writer.partitions
        }
        scale_metrics = {
            "target_bytes": target_bytes,
            "source_bytes": source_bytes,
            "overshoot_bytes": max(0, source_bytes - target_bytes),
            "sessions_added": scale_sessions,
            "playback_events_added": chunk_rows_writer.rows_written,
            "cdn_requests_added": akash_writer.rows_written + nimbus_writer.rows_written,
            "chunk_rows": chunk_rows,
            "sessions_per_batch": sessions_per_batch,
            "batch_count": batch_number,
            "bounded_memory_writer": True,
            "arrival_dates": sorted(value.isoformat() for value in arrival_days),
        }
    else:
        source_bytes = directory_bytes(staging)
        arrival_days = set(player_by_arrival)

    # Calculate a run manifest with immutable source facts and local SHA-256 hashes.
    file_hashes = {}
    for path in sorted(staging.rglob("*")):
        if path.is_file():
            relative = path.relative_to(staging).as_posix()
            file_hashes[relative] = sha256_file(path)

    input_snapshots = {}
    if catalog_mode == "wikidata":
        catalogue_path = Path(args.catalog)
        input_snapshots["wikidata_catalogue"] = {
            "file_name": catalogue_path.name,
            "sha256": sha256_file(catalogue_path),
            "source": public_payload.get("source", "Wikidata Query Service"),
            "source_endpoint": public_payload.get("source_endpoint"),
            "license": public_payload.get("license"),
            "retrieved_at_utc": public_payload.get("retrieved_at_utc"),
            "record_count": len(public_records),
        }
    if pageviews_input is not None:
        input_snapshots["wikimedia_pageviews"] = pageviews_input
    manifest = {
        "dataset_name": "StreamBharat Synthetic OTT Lab" if catalog_mode == "synthetic" else "StreamBharat Hybrid OTT Lab",
        "dataset_type": "synthetic" if catalog_mode == "synthetic" else "hybrid",
        "schema_version": "1.0",
        "generator_version": GENERATOR_VERSION,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "business_period": {"start_date": start.isoformat(), "end_date": end.isoformat(), "days": args.days},
        "playback_arrival_period": {
            "start_date": min(arrival_days).isoformat() if arrival_days else None,
            "end_date": max(arrival_days).isoformat() if arrival_days else None,
        },
        "input_snapshots": input_snapshots,
        "configuration": {
            "seed": args.seed,
            "users": args.users,
            "catalog_mode": catalog_mode,
            "catalog_size": len(catalog),
            "sessions_generated": session_count + (scale_metrics or {}).get("sessions_added", 0),
            "playback_title_sampling": (
                "pageview_weighted"
                if pageviews_input is not None
                else "uniform_no_pageview_prior"
            ),
            "playback_sampling_cutoff_date": start.isoformat(),
        },
        "provenance": {
            "public_external": {
                "source": "Wikidata Query Service" if catalog_mode == "wikidata" else None,
                "source_url": public_payload.get("source_endpoint") if public_payload else None,
                "license": "CC0-1.0" if public_payload else None,
                "retrieved_at_utc": public_payload.get("retrieved_at_utc") if public_payload else None,
                "fields": (
                    ["title", "release_date", "genres", "original_languages", "runtime_minutes", "wikipedia_title"]
                    if public_payload else []
                ),
                "additional_signals": (
                    [{
                        "source": "Wikimedia Analytics API",
                        "license": "CC0-1.0",
                        "purpose": "External-interest prior for synthetic playback title sampling only",
                        "input_snapshot": "wikimedia_pageviews",
                    }]
                    if pageviews_input is not None else []
                ),
            },
            "synthetic_derived": {
                "fields": (
                    ["content_id", "partner_id", "tier", "age_rating", "duration_fallback_synthetic"]
                    if catalog_mode == "wikidata" else []
                ),
                "description": (
                    "StreamBharat identifiers and business attributes assigned to public catalogue records."
                    if catalog_mode == "wikidata"
                    else "No external source fields are used in synthetic-only mode."
                ),
            },
            "synthetic_generated": {
                "domains": ["catalogue" if catalog_mode == "synthetic" else "users", "users", "profiles", "playback", "subscriptions", "settlements", "search", "ratings", "ads", "cdn", "licences", "reference"],
                "description": (
                    "Catalogue metadata and all platform activity, commercial events and operational telemetry are generated test data."
                    if catalog_mode == "synthetic"
                    else "All platform activity, user-like records, commercial events and operational telemetry are generated test data."
                ),
            },
        },
        "quality_features": {
            "device_clock_skew": "A stable per-device client clock offset is applied.",
            "offline_uploads": "A small share of playback sessions arrive 1-3 days after client event time.",
            "playback_title_sampling": (
                pageviews_input["semantics"]
                if pageviews_input is not None
                else "Titles are sampled uniformly; no external-interest prior was supplied."
            ),
            "payment_failures": "A small share of renewal attempts fail; most have a later recovery event.",
            "cdn_status_variation": "HTTP 200, 206, 403 and 503 responses are represented.",
            "ad_fill": "Some free-tier ad breaks are deliberately unfilled.",
            "known_limitations": [
                "This is not the missing coursework dataset and does not reproduce its exact row counts.",
                "The public catalogue slice is movie metadata; series and episode relationships are not invented when Wikidata mode is selected.",
                "Synthetic-only catalogue titles are fictional and do not represent licensed or commercially available titles.",
                "Cast is empty when not obtained from the public source query; synthetic-only mode leaves cast empty.",
                "Published board metrics are intentionally left empty; no real business baseline is available.",
                "Licence rows and partner assignments are synthetic scenario data, not legal licensing facts.",
            ],
        },
        "storage": {
            "target_bytes": scale_metrics["target_bytes"] if scale_metrics else None,
            "source_bytes_excluding_manifest": source_bytes,
            "overshoot_bytes": scale_metrics["overshoot_bytes"] if scale_metrics else 0,
            "scale_generation": scale_metrics,
            "size_semantics": "All generated source files, excluding manifest.json; measured from on-disk file sizes.",
        },
        "row_counts": dict(counts),
        "files_sha256": file_hashes,
    }
    write_json(staging / "manifest.json", manifest)
    if target.exists():
        backup = target.with_name(target.name + ".backup")
        if backup.exists():
            raise FileExistsError(f"Refusing to replace output because backup exists: {backup}")
        target.rename(backup)
        try:
            staging.rename(target)
        except Exception:
            backup.rename(target)
            raise
        else:
            shutil.rmtree(backup)
    else:
        staging.rename(target)
    print("HYBRID DATASET GENERATED")
    print(f"  output: {target.resolve()}")
    print(f"  period: {start.isoformat()} through {end.isoformat()} ({args.days} days)")
    print(f"  users: {args.users}; catalogue titles: {len(catalog)}; mode: {catalog_mode}; seed: {args.seed}")
    print(f"  source bytes (excluding manifest): {source_bytes:,}")
    if scale_metrics:
        print(f"  scale target: {scale_metrics['target_bytes']:,}; overshoot: {scale_metrics['overshoot_bytes']:,} bytes")
    for name, count in sorted(counts.items()):
        print(f"  {name}: {count}")
    print("  provenance: synthetic-only catalogue and activity" if catalog_mode == "synthetic" else "  provenance: public catalogue metadata + generated OTT activity")
    print("  manifest: manifest.json")
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", default="data/external/wikidata/catalog.json")
    parser.add_argument("--catalog-mode", choices=["synthetic", "wikidata"], default="synthetic")
    parser.add_argument("--target-gib", type=float, default=0.0,
                        help="Grow source files incrementally to at least this many GiB; 0 disables scale expansion.")
    parser.add_argument("--chunk-rows", type=int, default=25000,
                        help="Maximum records per generated scale chunk.")
    parser.add_argument("--scale-sessions-per-batch", type=int, default=5000,
                        help="Bounded scale-generation batch size; smaller values reduce target overshoot.")
    parser.add_argument(
        "--pageviews",
        help="Optional Wikimedia pageview JSONL dated before --start-date, used only as a synthetic playback title-sampling prior",
    )
    parser.add_argument("--output", default="data/hybrid/raw")
    parser.add_argument("--start-date", default="2026-11-01")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--users", type=int, default=500)
    parser.add_argument("--catalog-size", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()

    if not 1 <= args.days <= 366:
        parser.error("--days must be between 1 and 366")
    if not 10 <= args.users <= 100000:
        parser.error("--users must be between 10 and 100000")
    if not 10 <= args.catalog_size <= 1000:
        parser.error("--catalog-size must be between 10 and 1000")
    if args.target_gib < 0 or args.target_gib > 100:
        parser.error("--target-gib must be between 0 and 100")
    if args.chunk_rows < 1000:
        parser.error("--chunk-rows must be at least 1000")
    if args.scale_sessions_per_batch < 100 or args.scale_sessions_per_batch > 20000:
        parser.error("--scale-sessions-per-batch must be between 100 and 20000")
    try:
        generate(args)
    except (FileNotFoundError, FileExistsError, ValueError, OSError, json.JSONDecodeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
