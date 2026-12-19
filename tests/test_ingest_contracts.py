"""Contract tests for the pydantic layer in src/ingestion/ingest.py.

These pin the behaviour Jay relies on: bad configuration fails at
startup, a corrupt manifest fails at load, and a changed population
API shape fails at the boundary - all with named errors.
"""

import importlib.util
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

INGEST_PATH = Path(__file__).resolve().parents[1] / "src" / "ingestion" / "ingest.py"
spec = importlib.util.spec_from_file_location("rearc_ingest", INGEST_PATH)
ingest = importlib.util.module_from_spec(spec)
sys.modules["rearc_ingest"] = ingest
spec.loader.exec_module(ingest)


def test_settings_defaults_are_valid():
    settings = ingest.IngestSettings()
    assert str(settings.bls_base_url).startswith("https://download.bls.gov/")
    assert settings.max_retries == 4
    assert settings.resolved_landing_path == "/Volumes/workspace/raw/landing"
    assert "jayapal.myaka02@gmail.com" in settings.user_agent


def test_settings_reject_bad_values():
    with pytest.raises(ValidationError):
        ingest.IngestSettings(bls_base_url="not a url")
    with pytest.raises(ValidationError):
        ingest.IngestSettings(max_retries=0)
    with pytest.raises(ValidationError):
        ingest.IngestSettings(contact_email="not-an-email")


def test_settings_read_rearc_env(monkeypatch):
    monkeypatch.setenv("REARC_CATALOG", "rearc_quest")
    settings = ingest.IngestSettings()
    assert settings.catalog == "rearc_quest"
    assert settings.resolved_landing_path == "/Volumes/rearc_quest/raw/landing"


def test_manifest_round_trip(tmp_path):
    manifest = ingest.Manifest(
        files={
            "pr.series": ingest.ManifestEntry(
                sha256="a" * 64,
                last_modified="Wed, 01 Jan 2025 00:00:00 GMT",
                size=123,
                source_url="https://download.bls.gov/pub/time.series/pr/pr.series",
                ingested_at="2025-01-01T00:00:00+00:00",
            )
        }
    )
    ingest.save_manifest(tmp_path, manifest)
    loaded = ingest.load_manifest(tmp_path)
    assert loaded.files["pr.series"].size == 123


def test_manifest_rejects_bad_sha(tmp_path):
    (tmp_path / "_manifest.json").write_text(
        '{"files": {"x": {"sha256": "xyz", "size": 1, "source_url": "u",'
        ' "ingested_at": "t"}}}',
        encoding="utf-8",
    )
    with pytest.raises(ValidationError):
        ingest.load_manifest(tmp_path)


def test_population_payload_contract():
    payload = ingest.PopulationPayload.model_validate(
        {"data": [{"Nation": "United States", "Year": 2024, "Population": 340110988}]}
    )
    assert payload.data[0].population == 340110988
    with pytest.raises(ValidationError):
        ingest.PopulationPayload.model_validate(
            {"data": [{"Nation": "United States", "Year": 2024, "Population": -5}]}
        )
    with pytest.raises(ValidationError):
        ingest.PopulationPayload.model_validate({"nope": []})
