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
    FILE_NAME, KINDS, UsageMeters, UsageMetersLoadError,
    check_variants_are_held, load)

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


# The smallest good variants block. A refusal document carries it wherever
# its fault is somewhere else, so that it differs from a good file in one
# thing only.
ONE = "variants:\n  A:\n    meters: []\n"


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


def test_smallest_good_file(tmp_path):
    _write(tmp_path, "schema_version: 1\n" + ONE)
    um = load(tmp_path)
    assert um.variants() == ("A",)
    assert um.meters_for("A") == ()


@pytest.mark.parametrize("block", ["variants: {}\n", "variants: { }\n",
                                   "variants:\n  {}\n"])
def test_a_file_that_lists_no_variant_is_refused(tmp_path, block):
    _write(tmp_path, "schema_version: 1\n" + block)
    with pytest.raises(UsageMetersLoadError) as ei:
        load(tmp_path)
    assert str(ei.value) == f"{FILE_NAME}: variants lists no variant"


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
    "repeated_top_key": "schema_version: 1\nschema_version: 1\n" + ONE,
    "repeated_variant": ("schema_version: 1\nvariants:\n  A:\n    meters: []\n"
                         f"  {MARK}: {{meters: []}}\n  A:\n    meters: []\n"),
    "repeated_inner_key": ("schema_version: 1\nvariants:\n  A:\n"
                           "    meters: []\n    meters: []\n"),
    "top_not_mapping": f"- {MARK}\n",
    "top_empty": "",
    "top_missing_key": "schema_version: 1\n",
    "top_extra_key": f"schema_version: 1\n{ONE}{MARK}: 1\n",
    "version_2": "schema_version: 2\n" + ONE,
    "version_string": f"schema_version: '{MARK}'\n{ONE}",
    "version_bool": "schema_version: true\n" + ONE,
    "variants_not_mapping": f"schema_version: 1\nvariants: [{MARK}]\n",
    "variants_null": "schema_version: 1\nvariants:\n",
    "variants_empty": "schema_version: 1\nvariants: {}\n",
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
    _write(tmp_path, b"schema_version: 1\n# \xff\xfe\n" + ONE.encode())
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
    "297db6bbad25ba32102b851206169cd1f19029b71dd995965175006b44981620")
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

class _Held:
    """Stands for the baseline registry: only the held variants are asked
    for at start."""

    def __init__(self, *variants):
        self._variants = list(variants)

    def all_variants(self):
        return sorted(self._variants)


GOOD_HELD = ("M1A2-SEPv3", "MRAD_Sensor")


@pytest.fixture
def restore_state(monkeypatch):
    monkeypatch.delenv("CM_USAGE_METERS_DIR", raising=False)
    asset_cm.set_usage_meters(None)
    asset_cm.set_baseline_registry(None)
    yield
    asset_cm.set_usage_meters(None)
    asset_cm.set_baseline_registry(None)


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
    asset_cm.set_baseline_registry(_Held(*GOOD_HELD))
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


# -- at start, every variant in the file has a held baseline -----------------

MISSPELT = "M1A2-SEPV3"          # the last letter but one in the wrong case


def _refused_start(monkeypatch, folder) -> str:
    monkeypatch.setenv("CM_USAGE_METERS_DIR", str(folder))
    with pytest.raises(UsageMetersLoadError) as ei:
        _main()._install_usage_meters()
    return str(ei.value)


def test_a_misspelt_variant_stops_the_start(
        restore_state, monkeypatch, tmp_path):
    assert MISSPELT != "M1A2-SEPv3" and MISSPELT.lower() == "m1a2-sepv3"
    _write(tmp_path, GOOD.replace("M1A2-SEPv3", MISSPELT))
    asset_cm.set_baseline_registry(_Held(*GOOD_HELD))
    message = _refused_start(monkeypatch, tmp_path)
    assert message == (
        "usage_meters.yaml: no held baseline has the platform variant of: "
        "variants entry 1 (2 baseline variant(s) held)")
    assert asset_cm._usage_meters is None


def test_a_refused_start_keeps_what_was_installed(
        restore_state, monkeypatch, tmp_path):
    before = UsageMeters({"MRAD_Sensor": ("count:moves",)})
    asset_cm.set_usage_meters(before)
    _write(tmp_path, GOOD.replace("M1A2-SEPv3", MISSPELT))
    asset_cm.set_baseline_registry(_Held(*GOOD_HELD))
    _refused_start(monkeypatch, tmp_path)
    assert asset_cm._usage_meters is before


@pytest.mark.parametrize("held, places", [
    (("MRAD_Sensor",), "variants entry 1"),
    (("M1A2-SEPv3",), "variants entry 2"),
    ((), "variants entry 1, variants entry 2"),
    (("UH-60M",), "variants entry 1, variants entry 2"),
    (("m1a2-sepv3", "MRAD_Sensor"), "variants entry 1"),
    (("M1A2-SEPv3 ", "MRAD_Sensor"), "variants entry 1"),
    (("M1A2-SEPv3", "MRAD_Sensor "), "variants entry 2"),
    (("M1A2", "MRAD_Sensor"), "variants entry 1"),
])
def test_each_entry_with_no_held_baseline_is_named_by_its_place(
        restore_state, monkeypatch, tmp_path, held, places):
    _write(tmp_path, GOOD)
    asset_cm.set_baseline_registry(_Held(*held))
    message = _refused_start(monkeypatch, tmp_path)
    assert message == (
        "usage_meters.yaml: no held baseline has the platform variant of: "
        f"{places} ({len(held)} baseline variant(s) held)")
    assert asset_cm._usage_meters is None


def test_the_refusal_carries_no_name_from_the_file_and_no_path(
        restore_state, monkeypatch, tmp_path):
    _write(tmp_path, GOOD.replace("M1A2-SEPv3", MARK))
    asset_cm.set_baseline_registry(_Held(*GOOD_HELD))
    message = _refused_start(monkeypatch, tmp_path)
    assert MARK not in message
    assert str(tmp_path) not in message
    for name in GOOD_HELD:
        assert name not in message


def test_the_place_is_the_place_in_the_file_not_in_sorted_order(
        restore_state, monkeypatch, tmp_path):
    text = (
        "schema_version: 1\n"
        "variants:\n"
        "  Zulu:\n    meters: []\n"
        "  Alpha:\n    meters: []\n"
        "  Mike:\n    meters: []\n")
    _write(tmp_path, text)
    asset_cm.set_baseline_registry(_Held("Alpha", "Mike"))
    assert "of: variants entry 1 (" in _refused_start(monkeypatch, tmp_path)
    asset_cm.set_baseline_registry(_Held("Zulu", "Mike"))
    assert "of: variants entry 2 (" in _refused_start(monkeypatch, tmp_path)


def test_a_held_baseline_with_no_entry_does_not_stop_the_start(
        restore_state, monkeypatch, tmp_path):
    _write(tmp_path, GOOD)
    asset_cm.set_baseline_registry(_Held(*GOOD_HELD, "UH-60M", "Other"))
    monkeypatch.setenv("CM_USAGE_METERS_DIR", str(tmp_path))
    _main()._install_usage_meters()
    assert asset_cm._usage_meters.variants() == GOOD_HELD


def test_a_file_with_no_variants_stops_the_start_whatever_is_held(
        restore_state, monkeypatch, tmp_path):
    """A file that lists no variant is refused by the loader, so the start
    stops with nothing held as it does with baselines held, and what was
    installed stays."""
    _write(tmp_path, GOOD)
    asset_cm.set_baseline_registry(_Held(*GOOD_HELD))
    monkeypatch.setenv("CM_USAGE_METERS_DIR", str(tmp_path))
    _main()._install_usage_meters()
    before = asset_cm._usage_meters
    _write(tmp_path, "schema_version: 1\nvariants: {}\n")
    for held in ((), GOOD_HELD):
        asset_cm.set_baseline_registry(_Held(*held))
        message = _refused_start(monkeypatch, tmp_path)
        assert message == f"{FILE_NAME}: variants lists no variant"
        assert asset_cm._usage_meters is before


def test_a_named_folder_with_no_baselines_installed_stops_the_start(
        restore_state, monkeypatch, tmp_path):
    """Nothing is installed when the baselines were never loaded: "none
    held" is not taken from "not asked yet"."""
    _write(tmp_path, GOOD)
    monkeypatch.setenv("CM_USAGE_METERS_DIR", str(tmp_path))
    with pytest.raises(RuntimeError) as ei:
        _main()._install_usage_meters()
    assert not isinstance(ei.value, UsageMetersLoadError)
    assert asset_cm._usage_meters is None


def test_a_bad_file_is_refused_before_the_baselines_are_asked_for(
        restore_state, monkeypatch, tmp_path):
    _write(tmp_path, BAD["version_2"])
    message = _refused_start(monkeypatch, tmp_path)
    assert "schema_version" in message


def test_with_no_folder_named_the_baselines_are_not_asked_for(
        restore_state, monkeypatch):
    class _Never:
        def all_variants(self):
            raise AssertionError("asked")
    asset_cm.set_baseline_registry(_Never())
    _main()._install_usage_meters()
    assert asset_cm._usage_meters is None


def test_the_shipped_copy_starts_with_the_shipped_baselines(
        restore_state, monkeypatch):
    from baselines.loader import make_registry
    registry = make_registry(REAL_BASELINES_DIR)
    asset_cm.set_baseline_registry(registry)
    monkeypatch.setenv("CM_USAGE_METERS_DIR", str(CONTRACT_COPY))
    _main()._install_usage_meters()
    assert list(asset_cm._usage_meters.variants()) == sorted(
        registry.all_variants())


def test_the_shipped_copy_with_one_baseline_short_stops_the_start(
        restore_state, monkeypatch, tmp_path):
    """Each shipped baseline in turn is left out of the folder the
    registry reads; the entry that then has no baseline is the one named."""
    import shutil
    from baselines.loader import make_registry
    files = sorted(REAL_BASELINES_DIR.glob("*.yaml"))
    in_file = load(CONTRACT_COPY).in_file_order()
    assert len(files) == len(in_file) == 4
    full = make_registry(REAL_BASELINES_DIR)
    seen = set()
    for n, left_out in enumerate(files):
        folder = tmp_path / f"short-{n}"
        folder.mkdir()
        for f in files:
            if f != left_out:
                shutil.copy(f, folder / f.name)
        registry = make_registry(folder)
        gone = set(full.all_variants()) - set(registry.all_variants())
        assert len(gone) == 1
        place = in_file.index(gone.pop()) + 1
        seen.add(place)
        asset_cm.set_baseline_registry(registry)
        message = _refused_start(monkeypatch, CONTRACT_COPY)
        assert message == (
            "usage_meters.yaml: no held baseline has the platform variant "
            f"of: variants entry {place} (3 baseline variant(s) held)")
        assert asset_cm._usage_meters is None
    assert seen == {1, 2, 3, 4}


def test_the_check_takes_any_collection_of_held_names():
    um = UsageMeters({"B": (), "A": ("count:moves",)})
    assert um.in_file_order() == ("B", "A")
    for held in (["A", "B"], ("B", "A"), {"A", "B"}, iter(["A", "B", "C"])):
        assert check_variants_are_held(um, held) is None
    with pytest.raises(UsageMetersLoadError) as ei:
        check_variants_are_held(um, ["A", "A", "C"])
    assert str(ei.value).endswith(
        "of: variants entry 1 (2 baseline variant(s) held)")
