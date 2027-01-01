"""HTTP API subpackage.

``app`` is loaded lazily: collector modules import
``us_equity_data_api.api.provenance`` (fingerprint/require/sha),
and eagerly importing routes here made those collectors crash
with a circular import when they were the entry point
(``python -m us_equity_data_api.collectors.universe ...``),
because routes imports the collectors back.
"""

__all__ = ["app"]


def __getattr__(name):
    if name == "app":
        from us_equity_data_api.api.routes import app

        return app
    raise AttributeError(name)
