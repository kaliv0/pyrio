import json
from collections import namedtuple

import pytest

from pyrio import DictItem


def test_dict_item_map(json_dict):
    dictitem = DictItem(key="data", value=json_dict)
    assert dictitem.key == "data"
    assert dictitem.value == (
        DictItem(key="Name", value="Jennifer Smith"),
        DictItem(key="Security_Number", value=7867567898),
        DictItem(key="Phone", value="555-123-4568"),
        DictItem(key="Email", value=(DictItem(key="primary", value="jen123@gmail.com"),)),
        DictItem(key="Hobbies", value=["Reading", "Sketching", "Horse Riding"]),
        DictItem(key="Job", value=None),
    )


def test_dict_item_map_nested_dict(nested_json):
    dictitem = DictItem(key="data", value=json.loads(nested_json))
    assert dictitem.value == (
        DictItem(
            key="user",
            value=(
                DictItem(key="Name", value="John"),
                DictItem(key="Phone", value="555-123-4568"),
                DictItem(key="Security Number", value="3450678"),
            ),
        ),
        DictItem(
            key="super_user",
            value=(
                DictItem(key="Name", value="sudo"),
                DictItem(key="Email", value="admin@sudo.su"),
                DictItem(key="Some Other Number", value="000-0011"),
            ),
        ),
        DictItem(
            key="fraud",
            value=(
                DictItem(key="Name", value="Freud"),
                DictItem(key="Email", value="ziggy@psycho.au"),
            ),
        ),
    )


def test_dict_item_repr(json_dict):
    assert str(DictItem(key="data", value=json_dict)) == (
        "DictItem(key='data', value=("
        "DictItem(key='Name', value='Jennifer Smith'), "
        "DictItem(key='Security_Number', value=7867567898), "
        "DictItem(key='Phone', value='555-123-4568'), "
        "DictItem(key='Email', value=(DictItem(key='primary', value='jen123@gmail.com'),)), "
        "DictItem(key='Hobbies', value=['Reading', 'Sketching', 'Horse Riding']), "
        "DictItem(key='Job', value=None)))"
    )


def test_dict_item_eq(json_dict, nested_json):
    assert DictItem(key="data", value=json.loads(nested_json)) == DictItem(
        key="data", value=json.loads(nested_json)
    )
    assert DictItem(key="foo", value=json.loads(nested_json)) != DictItem(
        key="data", value=json.loads(nested_json)
    )
    assert DictItem(key="data", value=json_dict) != DictItem(key="data", value=json.loads(nested_json))


@pytest.mark.parametrize("other", [1, None, ("a", 1), {"a": 1}])
def test_dict_item_not_equal_to_other_types(other):
    item = DictItem("a", 1)
    assert item != other
    assert other != item
    assert item in [other, item]


@pytest.mark.parametrize("value", ["John", 42, (1, 2, 3), None])
def test_dict_item_hash_returns_int(value):
    assert isinstance(hash(DictItem(key="k", value=value)), int)


@pytest.mark.parametrize("value", ["John", 42, (1, 2, 3)])
def test_dict_item_hash_consistency(value):
    item = DictItem(key="k", value=value)
    other = DictItem(key="k", value=value)
    assert item == other
    assert hash(item) == hash(other)


@pytest.mark.parametrize(
    "value,expected_type",
    [([1, 2, 3], "list"), ({"a": 1}, "dict"), ({"list": [1, 2], "dict": {"a": 1}}, "dict")],
)
def test_dict_item_hash_unhashable_value_raises(value, expected_type):
    with pytest.raises(TypeError) as e:
        hash(DictItem(key="k", value=value))
    assert str(e.value) == f"unhashable type: 'DictItem' (value of type '{expected_type}' is unhashable)"


def test_dict_item_unpack():
    key, value = DictItem("a", 1)
    assert key == "a"
    assert value == 1


def test_dict_item_unpack_mapped_nested_value():
    key, value = DictItem("data", {"x": 1, "y": 2})
    assert key == "data"
    assert value == (DictItem("x", 1), DictItem("y", 2))


def test_dict_item_value_cached_for_dict():
    item = DictItem("data", {"a": 1, "b": {"c": 2}})
    first = item.value
    second = item.value
    assert first is second
    assert first == (
        DictItem("a", 1),
        DictItem("b", (DictItem("c", 2),)),
    )


def test_dict_item_value_uncached_for_scalar():
    item = DictItem("job", None)
    assert item.value is None
    assert item._mapped is None


def test_dict_item_match():
    match DictItem("a", 1):
        case DictItem(key=k, value=v):
            assert k == "a"
            assert v == 1
        case _:
            pytest.fail("DictItem did not match")


def test_dict_item_with_key_and_value():
    item = DictItem("a", 1)
    assert item.with_key("b") == DictItem("b", 1)
    assert item.with_value(2) == DictItem("a", 2)
    assert item.with_key("b").with_value(None) == DictItem("b", None)
    assert item == DictItem("a", 1)  # original stays unchanged


def test_dict_item_entries():
    item = DictItem("user", {"Name": "Ada", "id": 1})
    assert item.entries().map(lambda x: x.key).to_list() == ["Name", "id"]
    assert item.entries().to_dict() == {"Name": "Ada", "id": 1}


def test_dict_item_entries_requires_mapping():
    with pytest.raises(TypeError) as e:
        DictItem("a", [1, 2]).entries()
    assert str(e.value) == "entries() expects a mapping value, got 'list' instead"


def test_dict_item_key_of_value_of():
    item = DictItem("a", 1)
    assert DictItem.key_of(item) == "a"
    assert DictItem.value_of(item) == 1


@pytest.mark.parametrize(
    "item, expected",
    [
        (DictItem("a", None), DictItem("a", "N/A")),
        (DictItem("b", 0), DictItem("b", 0)),
        (DictItem("c", ""), DictItem("c", "")),
        (("a", None), ("a", "N/A")),
        (None, "N/A"),
        (("b", 0), ("b", 0)),
        (("c", ""), ("c", "")),
    ],
)
def test_dict_item_replace_null(item, expected):
    assert DictItem.replace_null("N/A")(item) == expected


@pytest.mark.parametrize("item", [{"a": None}, ["a", None], "foo"])
def test_dict_item_replace_null_keeps_other_types(item):
    assert DictItem.replace_null("N/A")(item) == item


@pytest.mark.parametrize(
    "item, expected",
    [
        (DictItem("a", None), DictItem("a", 0)),
        (DictItem("a", {"b": None, "c": [1, None]}), DictItem("a", {"b": 0, "c": [1, 0]})),
        (DictItem("a", {None, "b", (1, None)}), DictItem("a", {0, "b", (1, 0)})),
        (DictItem("a", frozenset({None, "b"})), DictItem("a", frozenset({0, "b"}))),
        (("a", {"b": None}), ("a", {"b": 0})),
        ({"a": (None, "b")}, {"a": (0, "b")}),
        (None, 0),
        ("foo", "foo"),
    ],
)
def test_dict_item_replace_null_recursive(item, expected):
    assert DictItem.replace_null(0, recursive=True)(item) == expected


@pytest.mark.parametrize(
    "recursive, value, expected",
    [(False, None, 0), (True, None, 0), (True, {"b": None}, {"b": 0})],
)
def test_dict_item_replace_null_keeps_namedtuple(recursive, value, expected):
    Pair = namedtuple("Pair", "key value")
    result = DictItem.replace_null(0, recursive=recursive)(Pair("a", value))
    assert isinstance(result, Pair)
    assert result == Pair("a", expected)


def test_dict_item_replace_null_does_not_change_source():
    source = {"b": None}
    DictItem.replace_null(0, recursive=True)(DictItem("a", source))
    assert source == {"b": None}
