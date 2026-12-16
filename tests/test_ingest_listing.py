"""Tests for the BLS directory listing parser in the ingestion module.

The point of the parser is that no filename is hardcoded: whatever the
listing contains today is what gets ingested. These tests pin that
behaviour with a small fake listing, including a file that does not
exist in the real folder today.
"""

from ingestion.ingest import parse_listing, sha256_of_bytes

LISTING_HTML = """
<html><body>
<a href="/pub/time.series/">[To Parent Directory]</a>
<a href="pr.series">pr.series</a>
<a href="pr.data.1.AllData">pr.data.1.AllData</a>
<a href="pr.brand_new_file">pr.brand_new_file</a>
</body></html>
"""


def test_parse_listing_finds_all_files_including_new_ones():
    names = parse_listing(LISTING_HTML, "https://download.bls.gov/pub/time.series/pr/")
    assert "pr.series" in names
    assert "pr.data.1.AllData" in names
    assert "pr.brand_new_file" in names


def test_parse_listing_skips_parent_directory():
    names = parse_listing(LISTING_HTML, "https://download.bls.gov/pub/time.series/pr/")
    assert "time.series" not in names
    assert ".." not in names


REAL_LISTING_HTML = r"""
<pre><A HREF=\"/pub/time.series/\">[To Parent Directory]</A><br>
12/8/2026  8:30 AM  102 <A HREF=\"/pub/time.series/pr/pr.class\">pr.class</A><br>
12/8/2026  8:30 AM  46068 <A HREF=\"/pub/time.series/pr/pr.series\">pr.series</A><br>
</pre>
"""


def test_parse_listing_handles_real_iis_format():
    # Regression test: the live listing uses uppercase HREF with
    # backslash-escaped quotes. A lowercase-only regex found zero files.
    names = parse_listing(REAL_LISTING_HTML, "https://download.bls.gov/pub/time.series/pr/")
    assert names == ["pr.class", "pr.series"]


def test_sha256_is_stable():
    assert sha256_of_bytes(b"abc") == sha256_of_bytes(b"abc")
    assert sha256_of_bytes(b"abc") != sha256_of_bytes(b"abd")
