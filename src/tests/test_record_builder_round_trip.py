"""
Every field of AsMaintainedRecord (and every dataclass nested in it) must
survive the hand-written `_dict_to_record`.

`_record_to_dict` is `dataclasses.asdict`, so it carries every field,
including ones added later. `_dict_to_record` is a hand-written constructor
and carries only what it names. A field added to the dataclass and not to
the builder serialises out and silently vanishes on the way back. These
tests build a record with every field set, from the dataclass's own
resolved types, so a new field is covered with no edit here.
"""
from __future__ import annotations

import dataclasses
import json
import sys
import types
import typing
import zlib
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from as_maintained.persistence_model import AsMaintainedRecord  # noqa: E402
from events import asset_cm  # noqa: E402


def _is_union(tp) -> bool:
    return typing.get_origin(tp) in (typing.Union, types.UnionType)


def _number(cls, name: str) -> int:
    """A non-zero number that differs from field to field, so a field read
    back from another field's key is seen."""
    return 1 + zlib.crc32(f"{cls.__name__}.{name}".encode()) % 100_000


def _value_for(tp, cls, name: str):
    """A non-default value chosen from the resolved type alone."""
    if _is_union(tp):
        inner = [a for a in typing.get_args(tp) if a is not type(None)]
        if len(inner) == 1:
            return _value_for(inner[0], cls, name)
    elif dataclasses.is_dataclass(tp):
        return filled(tp)
    elif tp is bool:  # before int: bool is an int subclass
        return True
    elif tp is str:
        return f"{cls.__name__}.{name}-value"
    elif tp is int:
        return _number(cls, name)
    elif tp is float:
        return _number(cls, name) + 0.5
    else:
        origin, args = typing.get_origin(tp), typing.get_args(tp)
        if origin is list and len(args) == 1:
            return [_element(args[0], cls, name, i) for i in (1, 2)]
        if origin is dict and len(args) == 2 and args[0] is str:
            return {f"{name}-key": _value_for(args[1], cls, name)}
    pytest.fail(f"no filler for type {tp!r} of field {cls.__name__}.{name}")


def _element(tp, cls, name: str, i: int):
    """List elements: two distinct values where the type allows."""
    v = _value_for(tp, cls, name)
    if isinstance(v, str):
        return f"{v}-{i}"
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v + i
    return v


def filled(cls):
    """An instance of dataclass `cls` with every field set to a non-default
    value, decided from the field's resolved type."""
    hints = typing.get_type_hints(cls)
    return cls(**{f.name: _value_for(hints[f.name], cls, f.name)
                  for f in dataclasses.fields(cls)})


def _reachable(cls, seen=None) -> list:
    seen = [] if seen is None else seen
    if cls in seen:
        return seen
    seen.append(cls)
    for tp in typing.get_type_hints(cls).values():
        stack = [tp]
        while stack:
            t = stack.pop()
            if dataclasses.is_dataclass(t):
                _reachable(t, seen)
            else:
                stack.extend(typing.get_args(t))
    return seen


_CLASSES = _reachable(AsMaintainedRecord)
_FIELD_NAMES = [f.name for f in dataclasses.fields(AsMaintainedRecord)]


def _default_of(f):
    if f.default is not dataclasses.MISSING:
        return f.default
    if f.default_factory is not dataclasses.MISSING:
        return f.default_factory()
    return dataclasses.MISSING


@pytest.mark.parametrize("cls", _CLASSES, ids=lambda c: c.__name__)
def test_filler_sets_every_field_to_a_non_default(cls):
    inst = filled(cls)
    for f in dataclasses.fields(cls):
        value, default = getattr(inst, f.name), _default_of(f)
        if default is dataclasses.MISSING:
            assert value, f"{cls.__name__}.{f.name} is empty or zero"
        else:
            assert value != default, (
                f"{cls.__name__}.{f.name} still has its default")


def check_field_survives(build, r, name: str) -> None:
    """The per-field check: field `name` of record `r` comes back equal
    through `build(_record_to_dict(r))`."""
    back = build(asset_cm._record_to_dict(r))
    assert getattr(back, name) == getattr(r, name), (
        f"AsMaintainedRecord.{name} did not survive _dict_to_record")


@pytest.mark.parametrize("name", _FIELD_NAMES)
def test_field_survives_round_trip(name):
    check_field_survives(asset_cm._dict_to_record, filled(AsMaintainedRecord), name)


def test_numbers_differ_from_field_to_field():
    """Two number fields with the same value would hide one read back from
    the other's key."""
    for cls in _CLASSES:
        inst = filled(cls)
        numbers = [getattr(inst, f.name) for f in dataclasses.fields(cls)
                   if type(getattr(inst, f.name)) in (int, float)]
        assert len(set(numbers)) == len(numbers), cls.__name__


def test_whole_record_round_trips():
    r = filled(AsMaintainedRecord)
    assert asset_cm._dict_to_record(asset_cm._record_to_dict(r)) == r


def test_whole_record_round_trips_through_stored_form():
    r = filled(AsMaintainedRecord)
    stored = json.loads(json.dumps(asset_cm._record_to_dict(r)))
    assert asset_cm._dict_to_record(stored) == r


def _walk(a, b, path: str) -> None:
    if dataclasses.is_dataclass(a):
        assert type(b) is type(a), (
            f"{path}: expected {type(a).__name__}, got {type(b).__name__}")
        for f in dataclasses.fields(a):
            _walk(getattr(a, f.name), getattr(b, f.name), f"{path}.{f.name}")
    elif isinstance(a, list):
        assert isinstance(b, list) and len(a) == len(b), f"{path}: list differs"
        for i, (x, y) in enumerate(zip(a, b)):
            _walk(x, y, f"{path}[{i}]")
    elif isinstance(a, dict):
        assert isinstance(b, dict) and a.keys() == b.keys(), (
            f"{path}: dict keys differ")
        for k in a:
            _walk(a[k], b[k], f"{path}[{k!r}]")


def test_nested_values_are_dataclass_instances_not_dicts():
    r = filled(AsMaintainedRecord)
    back = asset_cm._dict_to_record(asset_cm._record_to_dict(r))
    _walk(r, back, "record")


def test_filler_fails_by_name_on_a_type_it_does_not_know():
    odd = dataclasses.make_dataclass("Odd", [("blob", bytes)])
    with pytest.raises(pytest.fail.Exception, match="blob"):
        filled(odd)


@pytest.mark.parametrize("name", _FIELD_NAMES)
def test_detector_catches_a_builder_that_misses_a_field(name):
    """A builder that leaves out one field (here: the real builder, with
    that field put back to its default or to an empty value afterwards) is
    caught by the per-field check, for every field. Remove the check's
    assertion and this test fails."""
    f = next(f for f in dataclasses.fields(AsMaintainedRecord) if f.name == name)
    default = _default_of(f)
    if default is dataclasses.MISSING:
        default = type(getattr(filled(AsMaintainedRecord), name))()

    def missing_one(d):
        return dataclasses.replace(asset_cm._dict_to_record(d), **{name: default})

    with pytest.raises(AssertionError, match=f"AsMaintainedRecord.{name} did not survive"):
        check_field_survives(missing_one, filled(AsMaintainedRecord), name)


def _optional_fields() -> list[str]:
    return [f"{cls.__name__}.{name}"
            for cls in _CLASSES
            for name, tp in typing.get_type_hints(cls).items()
            if _is_union(tp) and type(None) in typing.get_args(tp)]


def test_no_optional_field_is_left_without_a_none_case():
    """The filler fills an optional field with its inner type, so the None
    branch of `_dict_to_record` is never exercised by the cases above. No
    field is optional today. One that becomes optional fails here until a
    case round-trips it as None and is added to this list."""
    with_none_case: list[str] = []
    assert sorted(set(_optional_fields()) - set(with_none_case)) == []
