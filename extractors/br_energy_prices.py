import pandas as pd
from pathlib import Path
import logging
import sys
from curl_cffi import requests as cffi_requests
from datetime import datetime
import time
import random
from typing import Optional
from import_utils import ensure_datasets_dir, save_dataset

# Offline compatibility
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class BrazilEnergyPriceExtractor:
    def __init__(self):
        self.logger = logging.getLogger(__name__)
        self.base_url = "https://dadosabertos.ccee.org.br/dataset/pld_media_diaria"
        self.datasets_dir = ensure_datasets_dir()
        self.output_filename = "BR_ENERGY_PRICES.csv"
        self.updates_file = self.datasets_dir / "Updates.xlsx"

        # Years to download (from 2021 to current year)
        current_year = datetime.now().year
        self.years = list(range(2021, current_year + 1))

        # Use curl_cffi with Chrome TLS fingerprint to bypass Akamai WAF
        self.session = cffi_requests.Session(impersonate='chrome')

    def _request_with_retry(self, url: str, timeout: int = 60, max_retries: int = 3) -> cffi_requests.Response:
        """Make a request with manual retry and exponential backoff."""
        last_error = None
        for attempt in range(max_retries):
            try:
                if attempt > 0:
                    wait = 2 ** attempt + random.uniform(0, 1)
                    logger.info(f"Retry {attempt}/{max_retries}, waiting {wait:.1f}s before next attempt...")
                    time.sleep(wait)
                resp = self.session.get(url, timeout=timeout)
                if resp.status_code == 403:
                    logger.warning(f"Got 403 for {url} (attempt {attempt + 1}/{max_retries})")
                    last_error = Exception(f"403 Forbidden: {url}")
                    continue
                return resp
            except Exception as e:
                logger.warning(f"Request error on attempt {attempt + 1}: {e}")
                last_error = e
        raise last_error

    def _load_cached_data(self) -> Optional[pd.DataFrame]:
        """Try to load previously saved dataset as a fallback."""
        cached_path = self.datasets_dir / self.output_filename
        if cached_path.exists():
            try:
                df = pd.read_csv(cached_path, parse_dates=['Month'])
                logger.info(
                    f"Loaded cached data from {cached_path} — {len(df)} rows, "
                    f"date range: {df['Month'].min()} to {df['Month'].max()}"
                )
                return df
            except Exception as e:
                logger.warning(f"Cached data exists but could not be read: {e}")
        return None

    def discover_csv_urls(self) -> dict:
        """Discover the actual CSV download URLs via CKAN API"""
        try:
            api_url = "https://dadosabertos.ccee.org.br/api/3/action/package_show?id=pld_media_diaria"
            resp = self._request_with_retry(api_url, timeout=30)
            if resp.status_code == 200:
                data = resp.json()
                if data.get('success'):
                    resources = data['result'].get('resources', [])
                    csv_urls = {}
                    for resource in resources:
                        name = resource.get('name', '')
                        url = resource.get('url', '')
                        for year in self.years:
                            if str(year) in name and url:
                                csv_urls[year] = url
                                break
                    if csv_urls:
                        logger.info(f"Discovered {len(csv_urls)} URLs via CKAN API")
                        return csv_urls
        except Exception as e:
            logger.warning(f"CKAN API attempt failed: {e}")

        logger.info("Using fallback: known working URLs")
        return {
            2021: "https://pda-download.ccee.org.br/s2aV2TfuTb2EQmKKY2Qg-w/content",
            2022: "https://pda-download.ccee.org.br/toeEwFnrRdi2lT7_ppiRfw/content",
            2023: "https://pda-download.ccee.org.br/WYOTpvY0QrmRKXx0bVT_ng/content",
            2024: "https://pda-download.ccee.org.br/jJSRhSl3SuGfKkCHVcQHxA/content",
            2025: "https://pda-download.ccee.org.br/by-H-ms8SLCvO0rerYBWTQ/content",
            2026: "https://pda-download.ccee.org.br/T09SGpnfRN-2ZaeWfHgrMw/content"
        }

    def fetch_year_data(self, year: int, url: str) -> pd.DataFrame:
        """Fetch data for a specific year"""
        try:
            logger.info(f"Downloading data for {year} from {url}")
            response = self._request_with_retry(url, timeout=60)
            response.raise_for_status()

            # Parse CSV (semicolon-separated, ISO-8859 encoding from server)
            from io import StringIO
            df = pd.read_csv(StringIO(response.text), sep=';', encoding='utf-8')
            logger.info(f"Successfully downloaded {len(df)} rows for {year}")
            logger.info(f"Columns: {df.columns.tolist()}")

            return df

        except Exception as e:
            logger.error(f"Error fetching data for {year}: {e}")
            return pd.DataFrame()
    
    def fetch_data(self) -> pd.DataFrame:
        """Fetch data from the CCEE Open Data Portal"""
        try:
            # Discover CSV URLs
            csv_urls = self.discover_csv_urls()
            
            # Download data for all years with delays to avoid rate limiting
            all_data = []
            for i, year in enumerate(self.years):
                if year in csv_urls:
                    if i > 0:
                        time.sleep(random.uniform(1.0, 3.0))
                    df = self.fetch_year_data(year, csv_urls[year])
                    if not df.empty:
                        all_data.append(df)
            
            if not all_data:
                raise ValueError("No data downloaded from any year")
            
            # Combine all years
            combined_df = pd.concat(all_data, ignore_index=True)
            logger.info(f"Combined data shape: {combined_df.shape}")
            
            return combined_df
            
        except Exception as e:
            logger.error(f"Error fetching data: {e}")
            raise
    
    def process_data(self, data: pd.DataFrame) -> pd.DataFrame:
        """Process the daily PLD data"""
        try:
            if data.empty:
                raise ValueError("No data to process")
            
            logger.info(f"Processing data shape: {data.shape}")
            logger.info(f"Original columns: {data.columns.tolist()}")
            
            # The data format from CCEE is:
            # MES_REFERENCIA, SUBMERCADO, DIA, PLD_MEDIA_DIA
            # We need to pivot this to have one row per date with columns for each submarket
            
            # First, create a proper date column by combining MES_REFERENCIA and DIA
            if 'DIA' in data.columns and 'MES_REFERENCIA' in data.columns:
                # DIA is the full date, MES_REFERENCIA is just the month reference
                data = data.copy()  # Create a copy to avoid SettingWithCopyWarning
                data['Date'] = pd.to_datetime(data['DIA'], errors='coerce')
            else:
                raise ValueError("Required columns DIA and MES_REFERENCIA not found")
            
            # Remove rows with invalid dates
            data = data.dropna(subset=['Date'])
            
            # Convert price to numeric (handle comma as decimal separator if needed)
            if 'PLD_MEDIA_DIA' in data.columns:
                if data['PLD_MEDIA_DIA'].dtype == 'object':
                    data['PLD_MEDIA_DIA'] = data['PLD_MEDIA_DIA'].astype(str).str.replace(',', '.').astype(float)
                else:
                    data['PLD_MEDIA_DIA'] = pd.to_numeric(data['PLD_MEDIA_DIA'], errors='coerce')
            
            # Standardize submarket names
            submarket_mapping = {
                'SUDESTE': 'Southeast',
                'SUL': 'South',
                'NORDESTE': 'Northeast',
                'NORTE': 'North',
                'SE': 'Southeast',
                'S': 'South',
                'NE': 'Northeast',
                'N': 'North'
            }
            
            if 'SUBMERCADO' in data.columns:
                data['Region'] = data['SUBMERCADO'].str.upper().map(submarket_mapping)
                # Log any unmapped values
                unmapped = data[data['Region'].isna()]['SUBMERCADO'].unique()
                if len(unmapped) > 0:
                    logger.warning(f"Unmapped submercados: {unmapped}")
                data = data.dropna(subset=['Region'])
            else:
                raise ValueError("SUBMERCADO column not found")
            
            # Pivot the data to have one row per date with columns for each region
            pivot_data = data.pivot_table(
                index='Date',
                columns='Region',
                values='PLD_MEDIA_DIA',
                aggfunc='mean'  # In case there are duplicates
            ).reset_index()
            
            logger.info(f"Pivoted data shape: {pivot_data.shape}")
            logger.info(f"Pivoted columns: {pivot_data.columns.tolist()}")
            
            # Sort by date
            pivot_data = pivot_data.sort_values('Date').reset_index(drop=True)
            
            # Convert to monthly averages (since the original extractor was expecting monthly data)
            pivot_data['Month'] = pivot_data['Date'].dt.to_period('M').dt.to_timestamp()
            
            # Group by month and calculate averages
            agg_dict = {}
            for col in ['Southeast', 'South', 'Northeast', 'North']:
                if col in pivot_data.columns:
                    agg_dict[col] = 'mean'
            
            if not agg_dict:
                raise ValueError("No regional price columns found after pivot")
            
            monthly_data = pivot_data.groupby('Month').agg(agg_dict).reset_index()
            
            # Ensure all expected columns exist
            for col in ['Southeast', 'South', 'Northeast', 'North']:
                if col not in monthly_data.columns:
                    logger.warning(f"Column {col} not found in data, adding with NaN")
                    monthly_data[col] = pd.NA
            
            # Reorder columns
            monthly_data = monthly_data[['Month', 'Southeast', 'South', 'Northeast', 'North']]
            
            logger.info(f"Final processed data shape: {monthly_data.shape}")
            if not monthly_data.empty:
                logger.info(f"Date range: {monthly_data['Month'].min()} to {monthly_data['Month'].max()}")
                logger.info(f"Sample data:\n{monthly_data.head()}")
            
            return monthly_data
            
        except Exception as e:
            logger.error(f"Error processing data: {e}")
            raise
    
    def save_data(self, df: pd.DataFrame) -> None:
        """Save the processed data to CSV"""
        try:
            # Save dataset
            output_path = save_dataset(df, self.output_filename, index=False)
            logger.info(f"Data saved successfully to {output_path}")
            
            # Update the tracking file
            self.update_tracking_file(df)
            
        except Exception as e:
            logger.error(f"Error saving data: {e}")
            raise
    
    def update_tracking_file(self, df: pd.DataFrame) -> None:
        """Update the tracking Excel file with latest data info"""
        try:
            if self.updates_file.exists():
                updates = pd.read_excel(self.updates_file)
                max_date = df["Month"].max()
                
                # Check if we have new data
                mask = updates["filename"] == self.output_filename
                if mask.any():
                    current_max = updates.loc[mask, "max_date"].iloc[0] if not updates.loc[mask, "max_date"].empty else None
                    if current_max != max_date:
                        updates.loc[mask, "max_date"] = max_date
                        updates.loc[mask, "change"] = "YES"
                        updates.to_excel(self.updates_file, index=False)
                        logger.info("Updates tracking file modified with new data")
            
        except Exception as e:
            logger.error(f"Error updating tracking file: {e}")
            # Don't raise here as this is not critical
            pass
    
    def run(self) -> None:
        """Main execution method"""
        try:
            logger.info("Starting Brazil Energy Price extraction from CCEE Open Data Portal")
            raw_data = self.fetch_data()
            df = self.process_data(raw_data)
            self.save_data(df)
            self._prepare_compatibility_offline(df)
            logger.info("Brazil Energy Price extraction completed successfully")

        except Exception as e:
            logger.error(f"Failed to extract fresh data: {e}")

            # --- Fallback: serve cached data so the pipeline doesn't crash ---
            cached = self._load_cached_data()
            if cached is not None:
                logger.warning(
                    "Using cached BR_ENERGY_PRICES data. Data may be stale — "
                    "check the CCEE portal and retry later."
                )
                # Re-save so the tracking file is still updated
                self.save_data(cached)
                self._prepare_compatibility_offline(cached)
                logger.info("Brazil Energy Price extraction completed with cached data")
                return

            # No cache available either — propagate the original error
            logger.error("No cached data available to fall back on.")
            raise

    def _prepare_compatibility_offline(self, df: pd.DataFrame) -> None:
        """Reshape wide regional columns to long + dims.region and record."""
        stats = getattr(self, "_run_stats", None)
        if stats is None:
            return
        value_cols = [c for c in ("Southeast", "South", "Northeast", "North") if c in df.columns]
        if not value_cols:
            logger.warning("No regional price columns to compatibility conversion")
            return
        long = (
            df.melt(id_vars=["Month"], value_vars=value_cols,
                    var_name="region", value_name="value")
            .dropna(subset=["value"])
            .assign(dims=lambda d: d["region"].map(lambda r: {"region": r}))
            .rename(columns={"Month": "date"})
            [["date", "value", "dims"]]
        )
        result = record_series(long, series_id="BR_ENERGY_PRICES", run_id=stats["run_id"])
        stats["rows_written"] += result.rows_written
        stats["rows_added"]   += result.rows_added
        stats["rows_revised"] += result.rows_revised
        logger.info(
            f"BR_ENERGY_PRICES compatibility hook: processed {result.rows_written}, "
            f"added {result.rows_added}, revised {result.rows_revised}"
        )


def run():
    """Entry point with Offline compatibility wrapper."""
    with track_run("br_energy_prices") as stats:
        extractor = BrazilEnergyPriceExtractor()
        extractor._run_stats = stats  # type: ignore[attr-defined]
        extractor.run()


if __name__ == "__main__":
    run()
