#!/usr/bin/env python
"""Tests for `unifi_protect_backup` package."""

import pytest  # type: ignore

from unifi_protect_backup.utils import (
    event_id_equivalent,
    is_event_id_tracked,
    normalize_websocket_event_id,
)


@pytest.fixture
def response():
    """Sample pytest fixture.

    See more at: http://doc.pytest.org/en/latest/fixture.html
    """
    # import requests
    # return requests.get('https://github.com/audreyr/cookiecutter-pypackage')


def test_content(response):
    """Sample pytest test function with the pytest fixture as an argument."""
    # from bs4 import BeautifulSoup
    # assert 'GitHub' in BeautifulSoup(response.content).title.string
    del response


def test_command_line_interface():
    """Test the CLI."""
    # runner = CliRunner()
    # result = runner.invoke(cli.main)
    # assert result.exit_code == 0
    # assert 'unifi-protect-backup' in result.output
    # help_result = runner.invoke(cli.main, ['--help'])
    # assert help_result.exit_code == 0
    # assert '--help  Show this message and exit.' in help_result.output


def test_normalize_websocket_event_id_keeps_full_uuid():
    uid = "bf7ffb86-92e6-4ee9-8613-63046a47b70c"
    cam = "69b01be8002c7f03e4000512"
    assert normalize_websocket_event_id(uid, cam) == uid


def test_normalize_websocket_event_id_strips_camera_suffix():
    uid = "bf7ffb86-92e6-4ee9-8613-63046a47b70c"
    cam = "69b01be8002c7f03e4000512"
    composite = f"{uid}-{cam}"
    assert normalize_websocket_event_id(composite, cam) == uid


def test_event_id_equivalent_legacy_prefix_vs_full_uuid():
    full = "bf7ffb86-92e6-4ee9-8613-63046a47b70c"
    short = "bf7ffb86"
    assert event_id_equivalent(full, short)
    assert event_id_equivalent(short, full)


def test_is_event_id_tracked_with_legacy_sqlite_row():
    full = "bf7ffb86-92e6-4ee9-8613-63046a47b70c"
    short = "bf7ffb86"
    assert is_event_id_tracked(full, {short})
    assert is_event_id_tracked(short, {full})
