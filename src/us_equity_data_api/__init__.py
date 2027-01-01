"""US Equity Data API: academic-scope US equity data collection + API."""
from us_equity_data_api.client import DataClient
from us_equity_data_api.version import __version__

__all__ = ["DataClient", "__version__"]
