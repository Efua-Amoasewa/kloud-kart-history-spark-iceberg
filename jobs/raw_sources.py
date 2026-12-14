"""
raw_sources.py -- find the raw export files a run needs. Read-only.

The exports are folders the generator wrote and they are evidence: nothing
here writes, moves or deletes. The folder names say *when a file arrived*,
not when its events happened, so a month's events are spread over its own
folders and the first days of the next month (late arrivals), and a month's
order lines can appear in a later re-export. These helpers return the files
that can hold a given month; the stages then filter rows by their own
timestamps, so a row is counted in exactly one month.
"""

import datetime as dt
import re
from pathlib import Path

import settings

LEGACY_FOLDER = re.compile(r"^year=(\d{4})$")
LEGACY_MONTH_FOLDER = re.compile(r"^month=(\d{2})$")
PLATFORM_FOLDER = re.compile(r"^ingest_date=(\d{4}-\d{2}-\d{2})$")
EXPORT_FOLDER = re.compile(r"^export_date=(\d{4}-\d{2}-\d{2})$")


class Month:
    """A calendar month, e.g. Month.parse("2026-02")."""

    def __init__(self, year, month):
        if not 1 <= month <= 12:
            raise ValueError(f"month must be 1-12, got {month}")
        self.year = year
        self.month = month

    @classmethod
    def parse(cls, text):
        match = re.fullmatch(r"(\d{4})-(\d{2})", text)
        if not match:
            raise ValueError(f"month must look like 2026-02, got {text!r}")
        return cls(int(match.group(1)), int(match.group(2)))

    @property
    def first_day(self):
        return dt.date(self.year, self.month, 1)

    @property
    def next_first_day(self):
        """First day of the following month (the exclusive end of this one)."""
        if self.month == 12:
            return dt.date(self.year + 1, 1, 1)
        return dt.date(self.year, self.month + 1, 1)

    def next(self):
        return Month(self.next_first_day.year, self.next_first_day.month)

    def __str__(self):
        return f"{self.year:04d}-{self.month:02d}"


def history_months():
    """Every month of the brief's history window, oldest first."""
    months = []
    current = Month(settings.HISTORY_START.year, settings.HISTORY_START.month)
    while current.first_day <= settings.HISTORY_END:
        months.append(current)
        current = current.next()
    return months


def dataset_root(dataset):
    """Folder holding one generated dataset ("history" or "dev")."""
    root = Path(settings.DATA_ROOT) / dataset
    if not (root / settings.CLICKSTREAM_DIR).is_dir():
        raise FileNotFoundError(
            f"{root} has no {settings.CLICKSTREAM_DIR}/ folder: generate the dataset first "
            f"(see README.md, 'Generate the data').")
    return root


def _parquet_files(folder):
    return sorted(str(path) for path in folder.glob("*.parquet"))


def legacy_event_files(root, month=None):
    """
    Legacy clickstream files (folders year=YYYY/month=MM, by arrival month).

    With a month, returns that month's folder and the next one, because
    late events land in the folder of the month they arrived in.
    """
    wanted = None
    if month is not None:
        wanted = {(month.year, month.month), (month.next().year, month.next().month)}
    files = []
    for year_dir in sorted((root / settings.CLICKSTREAM_DIR).iterdir()):
        year_match = LEGACY_FOLDER.match(year_dir.name)
        if not year_match:
            continue
        for month_dir in sorted(year_dir.iterdir()):
            month_match = LEGACY_MONTH_FOLDER.match(month_dir.name)
            if not month_match:
                continue
            key = (int(year_match.group(1)), int(month_match.group(1)))
            if wanted is None or key in wanted:
                files.extend(_parquet_files(month_dir))
    return files


def platform_event_files(root, month=None):
    """
    Platform clickstream files (folders ingest_date=YYYY-MM-DD, by arrival day).

    With a month, returns its days plus settings.LATE_ARRIVAL_DAYS of the next
    month, where that month's late events arrive.
    """
    files = []
    for day_dir in sorted((root / settings.CLICKSTREAM_DIR).iterdir()):
        match = PLATFORM_FOLDER.match(day_dir.name)
        if not match:
            continue
        ingest_day = dt.date.fromisoformat(match.group(1))
        if month is not None:
            last_day = month.next_first_day + dt.timedelta(days=settings.LATE_ARRIVAL_DAYS)
            if not month.first_day <= ingest_day < last_day:
                continue
        files.extend(_parquet_files(day_dir))
    return files


def order_export_folders(root, month=None):
    """
    Order export folders (export_date=YYYY-MM-DD), split by system.

    Returns (legacy_files, platform_files). Exports dated on or after
    settings.PLATFORM_ORDER_EXPORTS_FROM use the platform schema. With a month,
    every export dated after the month starts is included: a month's lines are
    in the following month's export and in any later re-export.
    """
    legacy, platform = [], []
    for export_dir in sorted((root / settings.ORDERS_DIR).iterdir()):
        match = EXPORT_FOLDER.match(export_dir.name)
        if not match:
            continue
        export_day = dt.date.fromisoformat(match.group(1))
        if month is not None and export_day <= month.first_day:
            continue
        target = platform if export_day >= settings.PLATFORM_ORDER_EXPORTS_FROM else legacy
        target.extend(_parquet_files(export_dir))
    return legacy, platform


def unexpected_folders(root):
    """Folders in the export that no reader recognises (reported, never read)."""
    known = (LEGACY_FOLDER, PLATFORM_FOLDER)
    strange = [str(path) for path in (root / settings.CLICKSTREAM_DIR).iterdir()
               if path.is_dir() and not any(p.match(path.name) for p in known)]
    strange += [str(path) for path in (root / settings.ORDERS_DIR).iterdir()
                if path.is_dir() and not EXPORT_FOLDER.match(path.name)]
    return sorted(strange)
