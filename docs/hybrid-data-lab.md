# StreamBharat Hybrid Data Lab

**Purpose:** provide a reproducible, inspectable data-engineering workload without depending on the missing course archive.

The default dataset mode is **fully synthetic and offline**:

- **Synthetic catalogue:** fictional catalogue entries, genres, languages, runtimes and release dates. They do not claim to describe real films or streaming rights.
- **Synthetic platform activity:** fictional users, profiles, playback, subscriptions, settlements, searches, ratings, advertising, CDN traffic, licences and business reference data.
- **Optional public-data mode:** Wikidata film metadata and an optional Wikimedia pageview sidecar can still be selected explicitly. Public article attention is used only as a prior for selecting titles in synthetic playback; it is never treated as OTT engagement.

Both modes produce a teaching workload, not a recovered copy of the original coursework dataset. Generated playback is not observed customer behaviour, and generated licence/partner rows are not legal or commercial evidence.

## 1. Why these sources

### Optional Wikidata mode — content metadata

Wikidata mode provides an externally sourced film catalogue. It fetches a bounded, recent-release slice through the public SPARQL endpoint. The retrieved snapshot is cached locally so later runs can be reproducible without refetching. This mode is optional; synthetic-only mode is the default and has no external catalogue dependency.

Source and policy:
- https://www.wikidata.org/wiki/Wikidata:Database_download
- https://www.wikidata.org/wiki/Wikidata:Licensing
- https://query.wikidata.org/

### Wikimedia Analytics — external attention signal

The pageviews script fetches daily English Wikipedia article pageviews for titles linked to the catalogue. It uses the agent=user series to exclude identified bots and automated traffic. These records are a public-attention signal, not a viewing count for StreamBharat.

Source and API reference:
- https://doc.wikimedia.org/generated-data-platform/aqs/analytics-api/reference/page-views.html
- https://doc.wikimedia.org/generated-data-platform/aqs/analytics-api/examples/page-metrics.html
- https://doc.wikimedia.org/generated-data-platform/aqs/analytics-api/documentation/access-policy.html

The pageview API needs a descriptive User-Agent. The client sends requests sequentially and writes a dated snapshot with its retrieval metadata.

## 2. Data flow

~~~mermaid
flowchart TD
    SYN["Seeded synthetic catalogue"] --> FACTORY["Dataset factory<br/>fixed seed + date range + size target"]
    WD["Optional Wikidata SPARQL<br/>CC0 film metadata"] --> SNAP["External catalogue snapshot"]
    SNAP --> FACTORY
    FACTORY --> RAW["Source-shaped OTT feeds<br/>data/hybrid or data/synthetic"]
    WV["Optional Wikimedia pageviews"] --> SIDE["External signal sidecar"]
    SIDE -. "sampling prior only" .-> FACTORY
    RAW --> REPLAY["Kafka replay producer"]
    REPLAY --> KAFKA["Kafka topic contracts"]
    KAFKA --> BRONZE["Append-only Bronze + DLQ"]
    BRONZE --> SILVER["Silver conformance"]
    SILVER --> GOLD["Gold analytics"]
    GOLD --> WAREHOUSE["PostgreSQL serving"]
    WAREHOUSE --> BI["Metabase dashboards"]
~~~

The seven-feed Kafka replay path consumes the generated player, subscription, settlement, search, rating, ad-break and ad-impression feeds. The factory also produces catalogue, licence, CDN and reference assets for the batch analytics exercises. The Wikimedia sidecar is currently a separate public-data input; it is not silently inserted into OTT playback metrics.

## 3. Generate the dataset

Use Python 3.10 or 3.11. The default synthetic workflow uses the Python standard library and makes no external API requests.

From the repository root, start with a small acceptance-sized fixture:

~~~bash
bash scripts/prepare_hybrid_dataset.sh \
  --catalog-mode synthetic \
  --output data/hybrid/acceptance \
  --start-date 2026-11-01 \
  --days 2 \
  --users 50 \
  --catalog-size 50 \
  --seed 42
~~~

After the preflight report passes, create an integration dataset:

~~~bash
bash scripts/prepare_hybrid_dataset.sh \
  --catalog-mode synthetic \
  --output data/hybrid/integration \
  --start-date 2026-11-01 \
  --days 7 \
  --users 500 \
  --catalog-size 200 \
  --seed 42
~~~

### Generate a 5 GiB source dataset

The scale mode first writes the same valid dimensions and source families, then adds playback and corresponding CDN events in bounded batches. Playback and CDN data are emitted as sorted chunk files; the generator measures actual on-disk source bytes and continues until the target is reached. The target is binary GiB (5 GiB = 5 × 1,073,741,824 bytes). Small batch-level overshoot is expected and is recorded in manifest.json.

~~~bash
bash scripts/prepare_hybrid_dataset.sh \
  --catalog-mode synthetic \
  --output data/hybrid/scale-5gib \
  --start-date 2026-11-01 \
  --days 7 \
  --users 10000 \
  --catalog-size 200 \
  --seed 42 \
  --target-gib 5 \
  --chunk-rows 25000 \
  --scale-sessions-per-batch 5000
~~~

Check available disk space before starting. The 5 GiB target refers to generated source files, not the expanded footprint after Delta tables, Kafka retention, Postgres data and checkpoints are created. Leave additional local disk headroom for those pipeline outputs. Do not run the scale profile as the first acceptance test.

The optional Wikidata-backed mode remains available for an externally sourced catalogue:

~~~bash
bash scripts/prepare_hybrid_dataset.sh \
  --catalog-mode wikidata \
  --output data/hybrid/wikidata-hybrid \
  --start-date 2026-11-01 \
  --days 7 \
  --users 500 \
  --catalog-size 200
~~~

Use --skip-pageviews to omit the optional pageview signal, or --reuse-catalog to reuse data/external/wikidata/catalog.json. The Wikidata and Wikimedia endpoints require network access; synthetic mode does not.

A successful preparation run writes manifest.json and a preflight report under logs/hybrid_preflight/. The manifest records the random seed, mode, date range, source row counts, checksums, provenance, measured source bytes and scale target/overshoot. Use a new output path for a new run. --overwrite replaces an existing output only after generation succeeds; the old directory is held as a backup during the final swap.

Suggested workload profiles:

| Profile | Users | Days | Catalogue titles | Target size | Purpose |
|---|---:|---:|---:|---:|---|
| Acceptance | 50 | 2 | 50 | Not size-targeted | Validate source contracts and preflight |
| Integration | 500 | 7 | 200 | Not size-targeted | Exercise seven-feed Kafka integration |
| Scale | 10,000 | 7 | 200 | 5 GiB | Benchmark large source ingestion and storage |

These are engineering profiles, not claims about the original course dataset's size or distributions.

## 4. Files produced

The generator writes to the requested output directory (default data/hybrid/raw/):

| Path | Format | Meaning |
|---|---|---|
| content/catalog_YYYY-MM-01.json | Nested JSON array | Monthly scenario snapshot. Public film metadata stays fixed to the retrieved Wikidata snapshot; partner and tier changes between months are generated and labelled for SCD Type 2 exercises |
| content/licences.csv | CSV | Synthetic regional availability periods; not legal licensing evidence |
| player/playback_YYYY-MM-DD.json and playback_YYYY-MM-DD_partNNNNN.jsonl | JSONL | Playback events partitioned by server-arrival date; scale chunks are individually sorted and replayed as a merged stream |
| app/users.json, app/profiles.json | JSONL | Fictional account and profile dimensions |
| app/ratings.json | JSONL | Generated profile-to-content ratings |
| billing/subscription_events.json | JSONL | Generated lifecycle events |
| billing/gateway_settlements.csv | CSV | Generated settlement outcomes |
| search/search_logs.json | JSONL | Generated search and click events |
| ads/ad_campaigns.csv | CSV | Generated campaign definitions |
| ads/ad_breaks.csv, ads/ad_impressions.csv | CSV | Generated ad opportunities and delivered impressions |
| cdn/akashcdn_YYYY-MM.log and akashcdn_YYYY-MM_partNNNNN.log | Access log | Generated AkashCDN-style requests; scale mode writes bounded chunks |
| cdn/nimbusedge_YYYY-MM.tsv and nimbusedge_YYYY-MM_partNNNNN.tsv | TSV | Generated NimbusEdge-style requests; scale mode writes bounded chunks |
| reference/*.csv | CSV | Generated partners, CDN edges/rates, city/state, genre mapping, plans and an empty published-metric register |
| manifest.json | JSON | Configuration, provenance, period, row counts and SHA-256 for every source file |

In Wikidata mode, the public catalogue snapshot is stored separately under data/external/wikidata/. The optional public-interest sidecar is stored under data/external/wikimedia/. Synthetic mode does not create or require either input.

## 5. Provenance and interpretation

| Data / field | Synthetic-only mode | Wikidata mode |
|---|---|---|
| Catalogue title, release date, genre, language, runtime | synthetic_generated | public_external when supplied by Wikidata |
| Wikidata QID, Wikipedia title and source URL | Not present | public_external |
| StreamBharat content ID, partner, tier and age rating | synthetic_generated | synthetic_derived |
| Account/profile IDs and attributes | synthetic_generated | synthetic_generated |
| Playback and session events | synthetic_generated | synthetic_generated |
| Subscription and settlement events | synthetic_generated | synthetic_generated |
| Search, ratings, ads and CDN requests | synthetic_generated | synthetic_generated |
| Licence, partner, plan and campaign rows | synthetic_generated scenario data | synthetic_generated scenario data |
| Daily Wikipedia article pageviews | Not used | public_external; optional title-sampling prior only |

Synthetic-only mode does not invent Wikidata QIDs, external source URLs or CC0 claims. Public content metadata is not proof of rights to stream a title. partner_id, tier, age rating and licence rows are generated engineering scenario attributes, not real commercial agreements. Cast and episode relationships are not invented.

## 6. Data-engineering behaviours represented

The generated source set contains deliberate, inspectable behaviour:

- client_ts and server_ts differ by a stable per-device clock offset and network arrival delay.
- A small share of playback sessions are offline downloads uploaded one to three days later. Playback files are named by server-arrival date, not client event date.
- Playback emits a start, five-minute heartbeat events and a final stop/complete event.
- Subscription attempts include paid starts and renewals; a small share of renewals fail and most failed attempts have a later recovery.
- Settlement rows are separate from subscription events so reconciliation is an actual join, not a precomputed answer.
- Free-tier ad breaks can be unfilled; only filled breaks produce an impression row.
- Two CDN providers use different log formats and provider-specific edge identifiers.
- Every source file is local and immutable for a run once generated; the manifest hashes it.

This is a controlled simulation. Its event distributions are assumptions, not statistically validated estimates of a real OTT platform.

## 7. Inspect and validate a run

~~~bash
python3 -m json.tool data/hybrid/raw/manifest.json
~~~

Verify checksums from the repository root:

~~~python
import hashlib
import json
from pathlib import Path

root = Path("data/hybrid/raw")
manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
failed = []
for relative, expected in manifest["files_sha256"].items():
    actual = hashlib.sha256((root / relative).read_bytes()).hexdigest()
    if actual != expected:
        failed.append(relative)
print("checksum failures:", failed)
if failed:
    raise SystemExit(1)
print("all source file checksums match")
~~~

For the Kafka replay producer, use the custom source root explicitly:

~~~bash
python3 producers/replay.py \
  --data data/hybrid/raw \
  --from 2026-11-01 \
  --to 2026-11-10 \
  --speed 0 \
  --seed 42 \
  --no-chaos \
  --bootstrap kafka:29092
~~~

Set the replay date range to cover the playback arrival period shown in manifest.json, not just the business-event period. Delayed offline uploads can arrive after the last client event day. Run the replay only against a fresh or deliberately reset Kafka/checkpoint/Delta/PostgreSQL environment; persistent offsets and checkpoints make naive reruns unsafe.

The original 20-user scripts/generate_demo_data.py and scripts/run_synthetic_demo.sh remain unchanged as the compact integration acceptance fixture. They are useful for quick smoke tests; they are not the full data factory.

## 8. Run the complete local hybrid pipeline

Start the services from the repository root on the host:

~~~bash
bash scripts/start_local_stack.sh
~~~

Then use the same Docker workspace for source preparation and pipeline execution. This ensures the generator, PySpark, Delta and Kafka clients use the versions installed with the project:

~~~bash
docker compose -f docker-compose.kafka.yml exec workspace \
  bash scripts/prepare_hybrid_dataset.sh

docker compose -f docker-compose.kafka.yml exec workspace \
  bash scripts/run_hybrid_pipeline.sh
~~~

The runner reads the playback **arrival period** from `manifest.json`, runs the separate hybrid preflight, executes Q1 catalogue flattening and Q2 playback clock cleaning, replays all seven event feeds, ingests Bronze, routes validation failures, builds Silver and Gold outputs, performs ad and revenue reconciliation, processes both CDN log formats for Q3, publishes available Delta products to PostgreSQL, and verifies the serving SQL and Metabase setup.

It writes a run-specific log and machine-readable evidence under `logs/hybrid_runs/<run-id>/`. The end-to-end acceptance report checks source-to-Bronze counts and required Delta/PostgreSQL outputs. A successful run is evidence for that local run and commit; it is not a production deployment or proof of equivalence to the missing coursework archive.

To exercise replay-time duplicates, late deliveries and poison records, add `--chaos`:

~~~bash
bash scripts/run_hybrid_pipeline.sh --chaos
~~~

Without `--chaos`, the generator's own device-clock offsets and offline uploads are still present. Replay-time chaos is deliberately separate so contributors can compare a clean transport run with an imperfect transport run. Use a clean, isolated Kafka/Delta/checkpoint environment for a first acceptance run. Reusing persistent Kafka topics and checkpoints is stateful; do not mistake a second replay for a fresh run.

Q1, Q2 and Q3 intermediate outputs are isolated under the run's evidence directory. Q2 records per-device offset reliability and the daily impact of clock correction; offline events retain their client event time. Q3 reads all generated monthly AkashCDN and NimbusEdge log files using provider-specific parsing and the generated edge reference, then calculates daily egress and regional cost from the generated rate card.

The preparation command calculates the pageview end date as the day before the requested simulation start. The generator rejects any pageview snapshot containing dates on or after the business period begins. This prevents using future article interest to weight earlier synthetic playback.

The preparation command supports cache reuse and skipping the optional pageview signal:

~~~bash
docker compose -f docker-compose.kafka.yml exec workspace \
  bash scripts/prepare_hybrid_dataset.sh --catalog-mode synthetic \
    --output data/hybrid/raw --users 50 --days 2 --catalog-size 50
~~~

## 9. Current limits — do not overstate compatibility

- The original course dataset is unavailable and has not been recreated.
- Synthetic-only catalogue entries are fictional and are not claims about real titles. Wikidata mode remains film-focused and does not invent TV series, seasons, episode relationships or cast lists.
- Monthly catalogue snapshots reuse one current public metadata snapshot. Any month-to-month partner or tier changes are synthetic scenario attributes, not historical Wikidata facts.
- The generated source directory follows the documented source file families, but it does not claim exact original row counts or complete Q1–Q20 acceptance.
- reference/published_metrics.csv is deliberately empty. There are no authentic board-published values to reconcile against.
- The generated licence, partner, plan and campaign data are scenario data, not real commercial agreements.
- The pageview sidecar is joined into a local external-interest feature file and can weight the generator's title selection using a prior-period signal. It is not itself a Kafka event feed, OTT play count, or watch-time measure, and is not currently a Gold/Metabase metric.
- A 5 GiB file-generation target is not proof that the full Kafka-to-Metabase pipeline can process that scale. First pass the small synthetic acceptance run, then benchmark the scale data separately and record resource use.

The remaining engineering gates are to run this pipeline from a clean environment, inspect its acceptance report, close any source-to-Bronze or transformation gaps, and then perform explicit Q1–Q20 gap analysis. The public-interest feature file is currently an external analytical sidecar; it is not inserted into OTT playback metrics or Kafka topics. Keep each gate separately evidenced.
