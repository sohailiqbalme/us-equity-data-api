"""Single source of truth for the package version.

Every other surface (README, CHANGELOG, the FastAPI ``version=``
argument, OpenAPI) must agree with ``__version__`` here; a unit test
asserts README/CHANGELOG/package agreement. Bump the version here
first, then update README.md and CHANGELOG.md in the same change.
"""

__version__ = "1.0.0"
VERSION = __version__

__all__ = ["__version__", "VERSION"]
