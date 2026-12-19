# Databricks notebook source
# MAGIC %md
# MAGIC # Ingestion: BLS productivity files + DataUSA population API
# MAGIC
# MAGIC What this does, in order:
# MAGIC 1. Lists the BLS time-series folder dynamically (no hardcoded filenames).
# MAGIC 2. Compares each remote file with a manifest stored in the Volume
# MAGIC    (SHA-256, Last-Modified, size). Unchanged files are skipped.
# MAGIC 3. Downloads only added or changed files, with a BLS-compliant
# MAGIC    User-Agent header that carries contact information.
# MAGIC 4. Logs files that disappeared at the source (never deletes silently).
# MAGIC 5. Saves the FULL DataUSA population API JSON response to the Volume.
# MAGIC
# MAGIC Run it as a Databricks Job (see databricks.yml) or interactively in a
# MAGIC notebook. It is also plain Python: every Databricks-specific call is
# MAGIC guarded, so the listing/manifest logic can be unit reviewed locally.

# COMMAND ----------

"""Idempotent ingestion of BLS files and the DataUSA population API."""

import hashlib
import json
import re
import time
from datetime import UTC, datetime
from pathlib import Path

import requests
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


# --------------------------------------------------------------------------
# Configuration, validated at startup by pydantic-settings. Values come
# from REARC_* environment variables (the bundle job sets them); defaults
# are for the dev target on Free Edition and are safe to run as-is. A bad
# value (a malformed URL, a retry count of 0, a contact string that is
# not an email) fails the run immediately with a named error, instead of
# surfacing later as a confusing HTTP or path failure.
# --------------------------------------------------------------------------
class IngestSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REARC_", extra="ignore")

    bls_base_url: HttpUrl = "https://download.bls.gov/pub/time.series/pr/"
    population_api_url: HttpUrl = (
        "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
        "?cube=acs_yg_total_population_1&drilldowns=Year%2CNation"
        "&locale=en&measures=Population"
    )
    contact_email: str = "jayapal.myaka02@gmail.com"
    catalog: str = "workspace"
    landing_path: str | None = None
    max_retries: int = Field(default=4, ge=1, le=10)

    @field_validator("contact_email")
    @classmethod
    def email_must_look_like_an_email(cls, value):
        if "@" not in value or "." not in value.split("@")[-1]:
            raise ValueError("contact_email must be an email address")
        return value

    @property
    def user_agent(self):
        # BLS data access policy: BLS reserves the right to block robots
        # that do not contain information that can be used to contact the
        # owner. This User-Agent is that contact information.
        return f"Rearc Data Quest - Jayapal Myaka ({self.contact_email})"

    @property
    def resolved_landing_path(self):
        return self.landing_path or f"/Volumes/{self.catalog}/raw/landing"


SETTINGS = IngestSettings()
BLS_BASE_URL = str(SETTINGS.bls_base_url)
POPULATION_API_URL = str(SETTINGS.population_api_url)
USER_AGENT = SETTINGS.user_agent
MANIFEST_NAME = "_manifest.json"
MAX_RETRIES = SETTINGS.max_retries


# --------------------------------------------------------------------------
# Data contracts, validated by pydantic. The manifest in the Volume and
# the population API response are both external state this job depends
# on; parsing them through a model means a corrupt manifest or a changed
# API shape fails loudly at the boundary, not silently downstream.
# --------------------------------------------------------------------------
class ManifestEntry(BaseModel):
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    last_modified: str | None = None
    size: int = Field(ge=0)
    source_url: str
    ingested_at: str
    records: int | None = None


class Manifest(BaseModel):
    files: dict[str, ManifestEntry] = {}
    population: ManifestEntry | None = None


class PopulationRecord(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    nation: str = Field(alias="Nation")
    year: int = Field(alias="Year", ge=1900, le=2100)
    population: int = Field(alias="Population", gt=0)


class PopulationPayload(BaseModel):
    data: list[PopulationRecord] = Field(min_length=1)


def get_widget(name, default):
    """Read a Databricks job widget if dbutils exists, else use default."""
    try:
        return dbutils.widgets.get(name)  # noqa: F821 - dbutils is injected
    except Exception:
        return default


def build_headers():
    return {"User-Agent": USER_AGENT}


def fetch_with_retries(session, url, stream=False):
    """GET with simple exponential backoff on 429 and 5xx responses."""
    delay_seconds = 2
    for attempt in range(1, MAX_RETRIES + 1):
        response = session.get(url, headers=build_headers(), stream=stream, timeout=120)
        if response.status_code in (429, 500, 502, 503, 504) and attempt < MAX_RETRIES:
            time.sleep(delay_seconds)
            delay_seconds *= 2
            continue
        response.raise_for_status()
        return response
    raise RuntimeError(f"Gave up fetching {url} after {MAX_RETRIES} attempts")


def parse_listing(html, base_url):
    """Extract file names from the BLS directory listing page.

    The listing is a plain HTML index. We take every href that is a bare
    file name (no slashes, no parent-directory link) and return it sorted.
    Nothing about the current file set is hardcoded here.
    """
    names = set()
    # The live BLS listing is old-style IIS HTML: uppercase HREF, and the
    # quotes may arrive backslash-escaped (HREF=\"...\"). Match href
    # case-insensitively and tolerate escaped or single quotes. An
    # earlier version matched only lowercase href="..." and parsed the
    # real listing to zero files; the regression test in
    # tests/test_ingest_listing.py pins the real format.
    pattern = r'href\s*=\s*\\?["\']?([^"\'\s>\\]+)'
    for href in re.findall(pattern, html, flags=re.IGNORECASE):
        href = href.strip()
        if href.endswith("/"):
            continue  # directory link (including the parent directory)
        name = href.split("/")[-1]
        if not name or name in (".", ".."):
            continue
        if name.startswith("?"):
            continue
        names.add(name)
    return sorted(names)


def sha256_of_bytes(content):
    return hashlib.sha256(content).hexdigest()


def load_manifest(landing_dir):
    manifest_path = landing_dir / MANIFEST_NAME
    if manifest_path.exists():
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
        if raw.get("population") == {}:
            raw["population"] = None  # pre-pydantic manifests used {}
        return Manifest.model_validate(raw)
    return Manifest()


def save_manifest(landing_dir, manifest):
    (landing_dir / MANIFEST_NAME).write_text(
        json.dumps(manifest.model_dump(mode="json", exclude_none=True), indent=2, sort_keys=True),
        encoding="utf-8",
    )


def ingest_bls(session, landing_dir, manifest):
    """Download added/changed BLS files. Returns a small run summary."""
    bls_dir = landing_dir / "bls"
    bls_dir.mkdir(parents=True, exist_ok=True)

    listing = fetch_with_retries(session, BLS_BASE_URL)
    remote_files = parse_listing(listing.text, BLS_BASE_URL)
    if not remote_files:
        raise RuntimeError("BLS listing parsed to zero files. Listing format changed?")

    known = manifest.files
    downloaded, skipped = [], []

    for name in remote_files:
        url = BLS_BASE_URL + name
        # A cheap HEAD first: if Last-Modified and size match the manifest
        # and the local file exists, we do not download the body at all.
        head = session.head(url, headers=build_headers(), timeout=60)
        remote_modified = head.headers.get("Last-Modified")
        remote_size = head.headers.get("Content-Length")
        previous = known.get(name)
        local_file = bls_dir / name
        if (
            previous
            and local_file.exists()
            and previous.last_modified == remote_modified
            and str(previous.size) == str(remote_size)
        ):
            skipped.append(name)
            continue

        response = fetch_with_retries(session, url)
        content = response.content
        digest = sha256_of_bytes(content)
        if previous and previous.sha256 == digest and local_file.exists():
            skipped.append(name)
            continue

        local_file.write_bytes(content)
        known[name] = ManifestEntry(
            sha256=digest,
            last_modified=response.headers.get("Last-Modified", remote_modified),
            size=len(content),
            source_url=url,
            ingested_at=datetime.now(UTC).isoformat(),
        )
        downloaded.append(name)

    removed = sorted(set(known) - set(remote_files))
    for name in removed:
        # Log only. A file vanishing at the source is a signal to review,
        # not a reason to silently delete landed history.
        print(f"REMOVED AT SOURCE (kept locally, review): {name}")

    manifest.files = known
    return {"downloaded": downloaded, "skipped": skipped, "removed_at_source": removed}


def ingest_population(session, landing_dir, manifest):
    """Save the full population API JSON response, hash-checked like BLS."""
    population_dir = landing_dir / "population"
    population_dir.mkdir(parents=True, exist_ok=True)
    target = population_dir / "population.json"

    response = fetch_with_retries(session, POPULATION_API_URL)
    content = response.content
    digest = sha256_of_bytes(content)
    previous = manifest.population
    if previous and previous.sha256 == digest and target.exists():
        return {"population": "skipped (unchanged)"}

    # Validate it really is the shape we expect before landing it: the
    # pydantic contract checks the data array exists, is non-empty, and
    # every record carries a plausible year and a positive population.
    try:
        payload = PopulationPayload.model_validate(json.loads(content.decode("utf-8")))
    except ValidationError as exc:
        raise RuntimeError(f"Population API response failed its contract: {exc}") from exc

    target.write_bytes(content)
    manifest.population = ManifestEntry(
        sha256=digest,
        size=len(content),
        source_url=POPULATION_API_URL,
        ingested_at=datetime.now(UTC).isoformat(),
        records=len(payload.data),
    )
    return {"population": f"downloaded ({len(payload.data)} records)"}


def main():
    landing_dir = Path(get_widget("landing_path", SETTINGS.resolved_landing_path))
    landing_dir.mkdir(parents=True, exist_ok=True)
    manifest = load_manifest(landing_dir)

    with requests.Session() as session:
        summary = ingest_bls(session, landing_dir, manifest)
        summary.update(ingest_population(session, landing_dir, manifest))

    save_manifest(landing_dir, manifest)
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    main()
