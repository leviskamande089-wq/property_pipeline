A lightweight, fault-tolerant Python ETL pipeline and automated analytics engine designed to ingest raw real estate listings, normalize erratic web-scraped data (prices, square meters, location aliases), and generate actionable investment signals (e.g., UNDERVALUED_BUY, OVERPRICED_TRAP).

🔑 Key Features
Strict Data Contracts (Pydantic): Enforces fast-failing, strongly typed schemas for incoming raw payloads.

Resilient Data Transformation:

Multi-currency support (e.g., USD to KES conversion at configurable exchange rates).

Unit normalization (e.g., standardizing sqft or sq ft to sqm).

Location normalization using alias mapping to prevent fragmented market clusters.

Statistical Signal Engine:

Aggregates localized rolling medians per region and property type.

Measures variance against baseline market rates.

Emits automated investment signals (UNDERVALUED_BUY, OVERPRICED_TRAP, HOLD_MARKET_RATE).

Low-Sample Safety Gate: Flag listings as INSUFFICIENT_DATA if sample thresholds aren't met to avoid skewed valuations.

Enterprise Logging: Built-in structured logging with error tracing for schema violations and missing assets.

🛠 Tech Stack
Language: Python 3.9+

Validation: Pydantic (v2)

Data Processing: Pandas, NumPy

Logging & Parsing: standard library logging, re, datetime

📁 Pipeline Architecture
Plaintext
  [ Raw Payload / Scraper ]
             │
             ▼
 ┌───────────────────────┐
 │ Pydantic Input Schema │ ── (Drop invalid/corrupt records)
 └───────────┬───────────┘
             │
             ▼
 ┌───────────────────────┐
 │ Data Transformation   │ ── (Currency conversion, unit standardizing, alias mapping)
 └───────────┬───────────┘
             │
             ▼
 ┌───────────────────────┐
 │ Baseline Calculation  │ ── (Compute local rolling median price/sqm)
 └───────────┬───────────┘
             │
             ▼
 ┌───────────────────────┐
 │ Investment Signals    │ ── (Variance scoring & risk rules)
 └───────────────────────┘
