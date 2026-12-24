"""Usage-meter declarations: the loader and its installation at start."""
from __future__ import annotations

import hashlib
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from events import asset_cm
from usage_meters.loader import (
    FILE_NAME, KINDS, UsageMeters, UsageMetersLoadError, load)

MARK = "ZZ-BAD-VALUE-ZZ"

GOOD = """\
schema_version: 1
variants:
  M1A2-SEPv3:
    meters:
      - "duration:emitting"
      - "count:moves"
      - "count:rounds"
  MRAD_Sensor:
    meters: []
"""


def _write(folder: Path, text: str | bytes) -> Path:
    path = folder / FILE_NAME
    if isinstance(text, bytes):
        path.write_bytes(text)
    else:
        path.write_text(text, encoding="utf-8")
    return path


def test_good_file(tmp_path):
    _write(tmp_path, GOOD)
    um = load(tmp_path)
    assert um.variants() == ("M1A2-SEPv3", "MRAD_Sensor")
    assert um.meters_for("M1A2-SEPv3") == KINDS
    assert um.meters_for("MRAD_Sensor") == ()
    assert um.meters_for("other") is None


def test_empty_variants(tmp_path):
    _write(tmp_path, "schema_version: 1\nvariants: {}\n")
    um = load(tmp_path)
    assert um.variants() == ()
    assert um.meters_for("x") is None


def test_immutable(tmp_path):
    _write(tmp_path, GOOD)
    um = load(tmp_path)
    with pytest.raises(AttributeError):
        um.anything = 1


def _doc(variants_block: str, head: str = "schema_version: 1\n") -> str:
    return head + variants_block


BAD = {
    "not_yaml": "a: [unclosed\n",
    "not_yaml_carrying_text": f"{MARK}: [{MARK}\n{MARK}: }}\n",
    "repeated_top_key": ("schema_version: 1\nschema_version: 1\n"
                         "variants: {}\n"),
    "repeated_variant": ("schema_version: 1\nvariants:\n  A:\n    meters: []\n"
                         f"  {MARK}: {{meters: []}}\n  A:\n    meters: []\n"),
    "repeated_inner_key": ("schema_version: 1\nvariants:\n  A:\n"
                           "    meters: []\n    meters: []\n"),
    "top_not_mapping": f"- {MARK}\n",
    "top_empty": "",
    "top_missing_key": "schema_version: 1\n",
    "top_extra_key": f"schema_version: 1\nvariants: {{}}\n{MARK}: 1\n",
    "version_2": "schema_version: 2\nvariants: {}\n",
    "version_string": f"schema_version: '{MARK}'\nvariants: {{}}\n",
    "version_bool": "schema_version: true\nvariants: {}\n",
    "variants_not_mapping": f"schema_version: 1\nvariants: [{MARK}]\n",
    "variant_key_not_string": ("schema_version: 1\nvariants:\n  7:\n"
                               "    meters: []\n"),
    "variant_key_empty": ("schema_version: 1\nvariants:\n  '':\n"
                          "    meters: []\n"),
    "variant_value_not_mapping": (f"schema_version: 1\nvariants:\n"
                                  f"  A: {MARK}\n"),
    "variant_value_extra_key": ("schema_version: 1\nvariants:\n  A:\n"
                                f"    meters: []\n    {MARK}: 1\n"),
    "variant_value_no_meters": ("schema_version: 1\nvariants:\n  A:\n"
                                f"    {MARK}: 1\n"),
    "meters_not_list": (f"schema_version: 1\nvariants:\n  A:\n"
                        f"    meters: {MARK}\n"),
    "meters_mapping": ("schema_version: 1\nvariants:\n  A:\n"
                       "    meters: {'count:rounds': 1}\n"),
    "meters_unknown_kind": (f"schema_version: 1\nvariants:\n  A:\n"
                            f"    meters: ['count:rounds', '{MARK}']\n"),
    "meters_item_not_string": ("schema_version: 1\nvariants:\n  A:\n"
                               "    meters: [3]\n"),
    "meters_duplicate": ("schema_version: 1\nvariants:\n  A:\n"
                         "    meters: ['count:moves', 'count:moves']\n"),
}


@pytest.mark.parametrize("name", sorted(BAD))
def test_refusals(tmp_path, name):
    folder = tmp_path / f"folder-{MARK.lower()}-x"
    folder.mkdir()
    _write(folder, BAD[name])
    with pytest.raises(UsageMetersLoadError) as ei:
        load(folder)
    text = str(ei.value)
    assert MARK not in text and MARK.lower() not in text
    assert str(folder) not in text and str(tmp_path) not in text
    assert FILE_NAME in text


def test_positions_are_named(tmp_path):
    _write(tmp_path, BAD["repeated_inner_key"])
    with pytest.raises(UsageMetersLoadError) as ei:
        load(tmp_path)
    assert "line 5, column 5" in str(ei.value)
    _write(tmp_path, BAD["meters_unknown_kind"])
    with pytest.raises(UsageMetersLoadError) as ei:
        load(tmp_path)
    assert "variants entry 1, meters item 2" in str(ei.value)
    assert "str" in str(ei.value)
    _write(tmp_path, BAD["not_yaml"])
    with pytest.raises(UsageMetersLoadError) as ei:
        load(tmp_path)
    assert "line " in str(ei.value) and "column " in str(ei.value)


def test_not_utf8(tmp_path):
    _write(tmp_path, b"schema_version: 1\n# \xff\xfe\nvariants: {}\n")
    with pytest.raises(UsageMetersLoadError) as ei:
        load(tmp_path)
    assert str(tmp_path) not in str(ei.value)


def test_folder_missing_or_not_a_directory(tmp_path):
    for target in (tmp_path / "nope", ):
        with pytest.raises(UsageMetersLoadError) as ei:
            load(target)
        assert str(tmp_path) not in str(ei.value)
    afile = tmp_path / "afile"
    afile.write_text("x")
    with pytest.raises(UsageMetersLoadError) as ei:
        load(afile)
    assert "not a directory" in str(ei.value)
    assert str(tmp_path) not in str(ei.value)


def test_file_absent_or_not_regular(tmp_path):
    with pytest.raises(UsageMetersLoadError) as ei:
        load(tmp_path)
    assert "file not found" in str(ei.value)
    (tmp_path / FILE_NAME).mkdir()
    with pytest.raises(UsageMetersLoadError) as ei:
        load(tmp_path)
    assert "not a regular file" in str(ei.value)
    assert str(tmp_path) not in str(ei.value)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any file")
def test_unreadable_file(tmp_path):
    path = _write(tmp_path, GOOD)
    path.chmod(0)
    try:
        with pytest.raises(UsageMetersLoadError) as ei:
            load(tmp_path)
    finally:
        path.chmod(0o600)
    assert "cannot be read" in str(ei.value)
    assert str(tmp_path) not in str(ei.value)


# -- the shipped declarations -------------------------------------------------

CONTRACT_COPY = Path(__file__).resolve().parent / "golden" / "contract"
CONTRACT_COPY_SHA256 = (
    "91aea62e052a19af8c3a03e7483e9f036ec55da544a5dde191932b6389d92123")
REAL_BASELINES_DIR = (
    Path(__file__).resolve().parents[3] / "openddil-contracts" / "baselines")


def test_contract_copy_is_the_pinned_bytes():
    """The file under golden/contract is a byte copy of the declarations
    file in the contracts repository. The hash pins the copy: a change to
    either side has to be made here on purpose."""
    raw = (CONTRACT_COPY / FILE_NAME).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == CONTRACT_COPY_SHA256


def test_contract_copy_loads_and_declares_today_s_two_meters():
    """This loader takes the shipped file, and for every variant in it the
    kinds are the two the service reads with no declarations installed."""
    um = load(CONTRACT_COPY)
    assert um.variants()
    for variant in um.variants():
        assert um.meters_for(variant) == asset_cm._METER_KEYS, variant
        assert set(um.meters_for(variant)) <= set(asset_cm.READABLE_METERS)


def test_contract_copy_lists_exactly_the_variants_with_a_baseline():
    from baselines.loader import make_registry
    registry = make_registry(REAL_BASELINES_DIR)
    um = load(CONTRACT_COPY)
    assert list(um.variants()) == sorted(registry.all_variants())


def test_contract_copy_installed_changes_no_baseline_s_meters(restore_state):
    """With the shipped file installed, every baseline's episode is read for
    the same kinds as with nothing installed."""
    from baselines.loader import make_registry
    registry = make_registry(REAL_BASELINES_DIR)
    asset_cm.set_baseline_registry(registry)
    try:
        ids = [registry.get(v).baseline_id for v in registry.all_variants()]
        assert ids
        before = [asset_cm._declared_meters(i) for i in ids]
        asset_cm.set_usage_meters(load(CONTRACT_COPY))
        after = [asset_cm._declared_meters(i) for i in ids]
    finally:
        asset_cm.set_baseline_registry(None)
    assert after == before == [(asset_cm._METER_KEYS, "")] * len(ids)


# -- installation at start ---------------------------------------------------

@pytest.fixture
def restore_state(monkeypatch):
    monkeypatch.delenv("CM_USAGE_METERS_DIR", raising=False)
    asset_cm.set_usage_meters(None)
    yield
    asset_cm.set_usage_meters(None)


def _main():
    import main as cm_main
    return cm_main


def test_install_unset_and_empty_install_nothing(restore_state, monkeypatch):
    _main()._install_usage_meters()
    assert asset_cm._usage_meters is None
    monkeypatch.setenv("CM_USAGE_METERS_DIR", "")
    _main()._install_usage_meters()
    assert asset_cm._usage_meters is None


def test_install_good_folder(restore_state, monkeypatch, tmp_path):
    _write(tmp_path, GOOD)
    monkeypatch.setenv("CM_USAGE_METERS_DIR", str(tmp_path))
    _main()._install_usage_meters()
    assert isinstance(asset_cm._usage_meters, UsageMeters)
    assert asset_cm._usage_meters.variants() == ("M1A2-SEPv3", "MRAD_Sensor")


def test_install_bad_folder_raises(restore_state, monkeypatch, tmp_path):
    _write(tmp_path, BAD["version_2"])
    monkeypatch.setenv("CM_USAGE_METERS_DIR", str(tmp_path))
    with pytest.raises(UsageMetersLoadError):
        _main()._install_usage_meters()
    assert asset_cm._usage_meters is None


def test_install_spaces_names_a_folder(restore_state, monkeypatch):
    monkeypatch.setenv("CM_USAGE_METERS_DIR", "   ")
    with pytest.raises(UsageMetersLoadError):
        _main()._install_usage_meters()
