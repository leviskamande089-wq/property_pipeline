from datetime import datetime, timezone
import logging
import re
from typing import Dict, List, Optional
import numpy as np
import pandas as pd
from pydantic import BaseModel, Field, ValidationError

# Configure Enterprise Structured Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger("PropertySignalEngine")


# =====================================================================
# 1. INGESTION & DATA VALIDATION SCHEMA (Pydantic Layer)
# =====================================================================
class RawListing(BaseModel):
    """
    Data Contract for incoming listings from scrapers/APIs.
    Fails fast if mandatory fields are missing or wrong types.
    """
    listing_id: str
    title: str
    location: str
    price: str
    size: str
    property_type: str
    date_listed: str


class ProcessedListing(BaseModel):
    """Cleaned & enriched record ready for store or analysis."""
    listing_id: str
    title: str
    clean_location: str
    property_type: str
    price_kes: float
    size_sqm: float
    price_per_sqm: float
    date_listed: datetime
    time_on_market_days: int


# =====================================================================
# 2. PRODUCTION TRANSFORM PIPELINE
# =====================================================================
class ProductionDataTransformer:
    def __init__(self, usd_to_kes_rate: float = 132.5):
        self.usd_rate = usd_to_kes_rate

    def clean_price(self, price_str: str) -> Optional[float]:
        """Cleans currency strings into standardized numeric KSh."""
        if not price_str or not isinstance(price_str, str):
            return None

        cleaned = price_str.replace(",", "").strip()

        # Isolate numeric payload
        match = re.search(r'(\d+(?:\.\d+)?)', cleaned)
        if not match:
            return None

        val = float(match.group(1))

        if "$" in cleaned:
            return round(val * self.usd_rate, 2)
        return round(val, 2)

    def clean_size(self, size_str: str) -> Optional[float]:
        """Converts varied square units (sqft, sqm) into standard SQM."""
        if not size_str or not isinstance(size_str, str):
            return None

        cleaned = size_str.lower().replace(",", "").strip()
        match = re.search(r'(\d+(?:\.\d+)?)', cleaned)
        if not match:
            return None

        val = float(match.group(1))

        # Convert Sq Ft to SQM
        if "sqft" in cleaned or "square feet" in cleaned or "sq ft" in cleaned:
            return round(val * 0.092903, 2)
        return round(val, 2)

    def normalize_location(self, loc_str: str) -> str:
        """Standardizes regional names to avoid duplicate clusters."""
        if not loc_str:
            return "Unknown"

        # Primary parsing logic
        loc = loc_str.split(",")[0].strip().title()

        # Production Alias Map (In production, load this from DB/Config)
        alias_map = {
            "Gikambura": "Kikuyu",
            "Lower Kabete": "Kabete",
            "Kileleshwa": "Kilimani"
        }
        return alias_map.get(loc, loc)

    def process_raw_stream(self, raw_records: List[Dict]) -> pd.DataFrame:
        """Processes and validates raw scraper payloads with fault tolerance."""
        valid_records: List[Dict] = []

        for raw in raw_records:
            try:
                # 1. Enforce Input Contract
                listing = RawListing(**raw)

                # 2. Transform Fields
                price_kes = self.clean_price(listing.price)
                size_sqm = self.clean_size(listing.size)

                # Drop invalid assets (e.g., unpriced or missing size)
                if price_kes is None or size_sqm is None or size_sqm <= 0:
                    logger.warning(f"Skipping record {listing.listing_id}: invalid price or size.")
                    continue

                clean_loc = self.normalize_location(listing.location)
                dt_listed = pd.to_datetime(listing.date_listed)

                # Dynamic age relative to current UTC execution date
                days_on_market = (datetime.now(timezone.utc).replace(tzinfo=None) - dt_listed).days
                price_per_sqm = round(price_kes / size_sqm, 2)

                # 3. Build Enriched Object
                processed = ProcessedListing(
                    listing_id=listing.listing_id,
                    title=listing.title,
                    clean_location=clean_loc,
                    property_type=listing.property_type,
                    price_kes=price_kes,
                    size_sqm=size_sqm,
                    price_per_sqm=price_per_sqm,
                    date_listed=dt_listed,
                    time_on_market_days=days_on_market
                )
                valid_records.append(processed.model_dump())

            except ValidationError as ve:
                logger.error(f"Schema Validation Failure on ID {raw.get('listing_id')}: {ve}")
            except Exception as e:
                logger.error(f"Unexpected Processing Error on ID {raw.get('listing_id')}: {e}")

        return pd.DataFrame(valid_records)


# =====================================================================
# 3. PRODUCTION SIGNAL ENGINE (Robust Analytics)
# =====================================================================
class InvestmentSignalEngine:
    def __init__(self, min_sample_size: int = 2, buy_threshold_pct: float = -15.0, trap_threshold_pct: float = 20.0):
        self.min_sample_size = min_sample_size
        self.buy_threshold = buy_threshold_pct
        self.trap_threshold = trap_threshold_pct

    def compute_market_baselines(self, historical_df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculates localized price medians and ensures sample sizes
        are large enough to prevent distorted baseline metrics.
        """
        baselines = historical_df.groupby(['clean_location', 'property_type'])['price_per_sqm'].agg(
            market_median='median',
            sample_count='count'
        ).reset_index()

        return baselines

    def generate_signals(self, current_df: pd.DataFrame, baselines_df: pd.DataFrame) -> pd.DataFrame:
        """Merges live batch against rolling baselines to emit signals."""
        if current_df.empty:
            return pd.DataFrame()

        merged = current_df.merge(baselines_df, on=['clean_location', 'property_type'], how='left')

        # Calculate Variance % against baseline
        merged['market_variance_pct'] = np.where(
            merged['market_median'].notnull(),
            ((merged['price_per_sqm'] - merged['market_median']) / merged['market_median']) * 100,
            np.nan
        )

        # Apply Signal Logic with Low-Sample Safety Gate
        conditions = [
            (merged['sample_count'] < self.min_sample_size),
            (merged['market_variance_pct'] <= self.buy_threshold),
            (merged['market_variance_pct'] >= self.trap_threshold)
        ]

        choices = [
            'INSUFFICIENT_DATA',
            'UNDERVALUED_BUY',
            'OVERPRICED_TRAP'
        ]

        merged['investment_signal'] = np.select(conditions, choices, default='HOLD_MARKET_RATE')

        return merged[[
            'listing_id', 'clean_location', 'property_type',
            'price_kes', 'price_per_sqm', 'market_median',
            'sample_count', 'market_variance_pct', 'investment_signal'
        ]]


# =====================================================================
# 4. PIPELINE ORCHESTRATION & RUNTIME
# =====================================================================
if __name__ == "__main__":
    logger.info("Starting Production Property Signal Pipeline...")

    # Simulated Live Scraper Dump
    raw_payload = [
        {"listing_id": "LX-001", "title": "Stunning 2 Bed Apartment", "location": "Ruaka", "price": "KSh 12,500,000",
         "size": "120 sqm", "property_type": "Apartment", "date_listed": "2026-05-10"},
        {"listing_id": "LX-002", "title": "Luxury 3BDR Penthouse", "location": "Kilimani ", "price": "KSh 35,000,000",
         "size": "180 m²", "property_type": "Apartment", "date_listed": "2026-02-14"},
        {"listing_id": "LX-003", "title": "4 Bed Modern Villa plus DSQ", "location": "Kikuyu",
         "price": "KSh 28,000,000", "size": "3,200 sqft", "property_type": "Townhouse", "date_listed": "2026-06-01"},
        {"listing_id": "LX-004", "title": "Gikambura Executive 4br", "location": "Gikambura, Kikuyu",
         "price": "$215,000", "size": "350 sqm", "property_type": "Townhouse", "date_listed": "2026-07-01"},
        {"listing_id": "LX-005", "title": "Quick Sale: 3 Bed house", "location": "Syokimau", "price": "KSh 11,000,000",
         "size": "210 sqm", "property_type": "Townhouse", "date_listed": "2026-07-15"},
        {"listing_id": "LX-006", "title": "Bargain plot", "location": "Athi River", "price": "Contact for Price",
         "size": "N/A", "property_type": "Land", "date_listed": "2026-07-16"}
    ]

    # Execute Transformation
    transformer = ProductionDataTransformer(usd_to_kes_rate=132.5)
    processed_df = transformer.process_raw_stream(raw_payload)
    logger.info(f"Successfully processed {len(processed_df)} valid listings.")

    # Execute Signal Engine
    engine = InvestmentSignalEngine(min_sample_size=2)
    baselines_df = engine.compute_market_baselines(processed_df)
    output_df = engine.generate_signals(processed_df, baselines_df)

    # Render Results
    logger.info("Execution complete. Final Signal Table:")
    print("\n", output_df.to_string(index=False))