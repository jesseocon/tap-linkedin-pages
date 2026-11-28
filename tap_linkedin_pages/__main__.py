"""Run the tap: python -m tap_linkedin_pages."""

from tap_linkedin_pages.tap import TapLinkedInPages

TapLinkedInPages.cli()
