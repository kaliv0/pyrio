import configparser
import csv
import importlib
import json
import os
import pickle
import shutil
import sys
import tomllib
from collections import UserDict
from decimal import Decimal
from pathlib import Path
from xml.parsers.expat import ExpatError

import pytest
import yaml

from pyrio import DictItem, Stream
from pyrio.exceptions import IllegalStateError, NoneTypeError, UnsupportedFormatError
from pyrio.fs import FileStream
from pyrio.io import ini_handler

INPUT = Path("./tests/resources/input")
EXPECTED = Path("./tests/resources/expected")

MAPPINGS = [".json", ".yaml", ".xml", ".toml", ".ini"]
DSVS = [".csv", ".tsv"]


def test_fs_requires_fs_extra(monkeypatch):
    monkeypatch.setitem(sys.modules, "aldict", None)
    sys.modules.pop("pyrio.fs", None)
    sys.modules.pop("pyrio.fs.file_stream", None)

    with pytest.raises(ModuleNotFoundError) as e:
        importlib.import_module("pyrio.fs")
    assert str(e.value) == "pyrio.fs requires the 'fs' extra. Install with: pip install pyrio[fs]"


def test_none_path_error():
    with pytest.raises(NoneTypeError) as e:
        FileStream(None)
    assert str(e.value) == "File path cannot be None"


def test_invalid_path_error():
    file_path = "./foo/bar.xyz"
    with pytest.raises(FileNotFoundError) as e:
        FileStream(file_path)
    assert str(e.value) == f"No such file or directory: '{file_path}'"


def test_path_is_dir_error():
    file_path = "./tests/resources/"
    with pytest.raises(IsADirectoryError) as e:
        FileStream(file_path)
    assert str(e.value) == f"Given path '{file_path}' is a directory"


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_read_files(suffix):
    assert FileStream.process(_build_input_path("flat", "foo", suffix), f_read=_prepare_f_read(suffix)).map(
        lambda x: f"{x.key}=>{x.value}"
    ).to_tuple() == (
        "abc=>xyz",
        "qwerty=>42",
    )


def test_yml_alias():
    assert FileStream(_build_input_path("flat", "foo", ".yml")).map(
        lambda x: f"{x.key}=>{x.value}"
    ).to_tuple() == (
        FileStream(_build_input_path("flat", "foo", ".yaml")).map(lambda x: f"{x.key}=>{x.value}").to_tuple()
    )


def test_cfg_alias():
    assert FileStream(_build_input_path("flat", "foo", ".cfg")).map(
        lambda x: f"{x.key}=>{x.value}"
    ).to_tuple() == (
        FileStream(_build_input_path("flat", "foo", ".ini")).map(lambda x: f"{x.key}=>{x.value}").to_tuple()
    )


def test_pkl_alias(tmp_file_dir):
    data = {"abc": "xyz"}
    pkl = tmp_file_dir / "alias.pkl"
    pkl.write_bytes(pickle.dumps(data))
    assert FileStream(pkl).map(lambda x: f"{x.key}=>{x.value}").to_tuple() == ("abc=>xyz",)


def test_ini_merge_defaults():
    assert FileStream(_build_input_path("options", "default_section", ".ini")).to_dict() == {
        "root": {"shared": "from_default", "Name": "Alice"},
        "root.child": {"shared": "from_default", "x": "1"},
    }


def test_ini_separate_defaults():
    assert FileStream.process(
        _build_input_path("options", "default_section", ".ini"),
        f_read={"merge_defaults": False},
    ).to_dict() == {
        "DEFAULT": {"shared": "from_default"},
        "root": {"Name": "Alice"},
        "root.child": {"x": "1"},
    }


def test_ini_merge_defaults_with_section_overrides():
    assert FileStream(_build_input_path("options", "default_override", ".ini")).to_dict() == {
        "app": {"shared": "from_default", "timeout": "30", "Name": "Alice"},
        "app.worker": {
            "shared": "overridden",
            "timeout": "30",
            "role": "worker",
        },
        "other": {"shared": "from_default", "timeout": "30", "x": "1"},
    }


def test_ini_separate_defaults_keeps_section_own_keys():
    assert FileStream.process(
        _build_input_path("options", "default_override", ".ini"),
        f_read={"merge_defaults": False},
    ).to_dict() == {
        "DEFAULT": {"shared": "from_default", "timeout": "30"},
        "app": {"Name": "Alice"},
        "app.worker": {"shared": "overridden", "role": "worker"},
        "other": {"x": "1"},
    }


def test_ini_default_load_is_flat_sections_and_strings():
    assert FileStream(_build_input_path("nested", "nested", ".ini")).to_dict() == {
        "first": {"second": "x, y, z"},
        "first.still-second": {"third": "42"},
    }


def test_ini_split_lists_flag():
    assert FileStream.process(
        _build_input_path("nested", "nested", ".ini"),
        f_read={"split_lists": True},
    ).to_dict() == {
        "first": {"second": ["x", "y", "z"]},
        "first.still-second": {"third": "42"},
    }


def test_ini_nest_sections_flag():
    assert FileStream.process(
        _build_input_path("nested", "nested", ".ini"),
        f_read={"nest_sections": True},
    ).to_dict() == {
        "first": {
            "second": "x, y, z",
            "still-second": {"third": "42"},
        },
    }


def test_ini_unwrap_root_flag():
    assert FileStream.process(
        _build_input_path("flat", "foo", ".ini"),
        f_read={"unwrap_root": True},
    ).to_dict() == {
        "abc": "xyz",
        "qwerty": "42",
    }


def test_ini_extra_keys_on_process():
    assert FileStream.process(
        _build_input_path("nested", "nested", ".ini"),
        nest_sections=True,
        split_lists=True,
    ).to_dict() == {
        "first": {
            "second": ["x", "y", "z"],
            "still-second": {"third": "42"},
        },
    }
    assert FileStream.process(
        _build_input_path("flat", "foo", ".ini"),
        unwrap_root=True,
    ).to_dict() == {
        "abc": "xyz",
        "qwerty": "42",
    }


def test_ini_dump_section_map(tmp_file_dir):
    out = tmp_file_dir / "sections.ini"
    with out.open("w") as f:
        ini_handler.dump({"root": {"abc": "xyz"}, "other": {"k": "v"}}, f)
    assert FileStream(out).to_dict() == {
        "root": {"abc": "xyz"},
        "other": {"k": "v"},
    }


def test_ini_dump_rejects_non_dict_section(tmp_file_dir):
    with pytest.raises(TypeError, match="must map to a dict"):
        with (tmp_file_dir / "bad.ini").open("w") as f:
            ini_handler.dump({"root": "not-a-dict"}, f)


def test_ini_dump_nest_sections(tmp_file_dir):
    out = tmp_file_dir / "nested_dump.ini"
    with out.open("w") as f:
        ini_handler.dump(
            {"first": {"second": ["x", "y"], "still-second": {"third": "42"}}},
            f,
            nest_sections=True,
        )
    text = out.read_text()
    assert "[first]" in text
    assert "[first.still-second]" in text
    assert "second = x, y" in text


def test_ini_dump_join_lists_false(tmp_file_dir):
    out = tmp_file_dir / "no_join.ini"
    with out.open("w") as f:
        ini_handler.dump({"root": {"v": ["a", "b"]}}, f, join_lists=False)
    assert "['a', 'b']" in out.read_text() or '["a", "b"]' in out.read_text()


def test_ini_extra_keys_on_save(tmp_file_dir):
    nested_out = tmp_file_dir / "nested.ini"
    FileStream(_build_input_path("nested", "nested", ".json")).save(
        nested_out,
        nest_sections=True,
    )
    nested_text = nested_out.read_text()
    assert "[first]" in nested_text
    assert "[first.still-second]" in nested_text
    assert "second = x, y, z" in nested_text

    wrapped_out = tmp_file_dir / "wrapped.ini"
    FileStream(_build_input_path("flat", "foo", ".json")).save(
        wrapped_out,
        wrap_root=True,
    )
    assert "[root]" in wrapped_out.read_text()
    assert FileStream.process(wrapped_out, unwrap_root=True).to_dict() == {
        "abc": "xyz",
        "qwerty": "42",
    }


def test_read_xml_custom_root():
    assert FileStream(_build_input_path("options", "custom_root", ".xml")).map(
        lambda x: f"{x.key}=>{x.value}"
    ).to_tuple() == (
        "abc=>xyz",
        "qwerty=>42",
    )


def test_read_xml_include_root():
    assert FileStream.process(_build_input_path("options", "custom_root", ".xml"), include_root=True).map(
        lambda x: f"root={x.key}: inner_records={str(Stream(x.value).to_dict())}"
    ).to_list() == ["root=my-root: inner_records={'abc': 'xyz', 'qwerty': '42'}"]


@pytest.mark.parametrize("suffix", DSVS)
def test_dsv(suffix):
    assert FileStream(str(INPUT / "dsv" / f"bar{suffix}")).map(
        lambda x: f"fizz: {x['fizz']}, buzz: {x['buzz']}"
    ).to_tuple() == (
        "fizz: 42, buzz: 45",
        "fizz: aaa, buzz: bbb",
    )


def test_read_plain_text():
    lorem = FileStream(str(INPUT / "plain" / "plain.txt"))
    assert lorem.map(lambda x: x.strip()).to_string("||") == (
        "Lorem ipsum dolor sit amet, consectetur adipisicing elit,"
        "||sed do eiusmod tempor incididunt ut labore et dolore magna aliqua."
        "||Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris"
        "||nisi ut aliquip ex ea commodo consequat."
        "||Duis aute irure dolor in reprehenderit in voluptate velit esse"
        "||cillum dolore eu fugiat nulla pariatur."
        "||Excepteur sint occaecat cupidatat non proident, sunt in culpa"
        "||qui officia deserunt mollit anim id est laborum."
    )


def test_read_plain_and_query():
    assert FileStream(str(INPUT / "plain" / "plain.txt")).map(lambda x: x.strip()).enumerate().filter(
        lambda line: "id" in line[1]
    ).to_dict() == {
        1: "sed do eiusmod tempor incididunt ut labore et dolore magna aliqua.",
        6: "Excepteur sint occaecat cupidatat non proident, sunt in culpa",
        7: "qui officia deserunt mollit anim id est laborum.",
    }


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_nested(suffix):
    assert FileStream.process(
        _build_input_path("nested", "nested", suffix), f_read=_prepare_f_read(suffix)
    ).map(lambda x: x.value).flat_map(
        lambda x: Stream(x).filter(lambda y: y.key == "second").flat_map(lambda z: z.value).to_tuple()
    ).to_list() == ["x", "y", "z"]


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_nested_dict(suffix):
    assert (
        FileStream.process(
            _build_input_path("nested", "nested_dicts", suffix), f_read=_prepare_f_read(suffix)
        )
        .filter(lambda outer: "user" not in outer.key)
        .map(
            lambda outer: (
                Stream(outer.value)
                .filter(lambda inner: inner.key == "Email")
                .map(
                    lambda inner: (
                        Stream(inner.value)
                        .filter(lambda deepest: deepest.key == "primary")
                        .map(lambda deepest: deepest.value)
                        .to_tuple()
                    )
                )
                .to_tuple()
            )
        )
        .flatten()
        .to_list()
    ) == ["johnny@bravo.cash", "ziggy@psycho.au"]


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_nested_filter_keys(suffix):
    assert (
        FileStream.process(_build_input_path("nested", "nested", suffix), f_read=_prepare_f_read(suffix))
        .filter(lambda x: x.key == "first")
        .map(lambda x: x.key)
        .to_list()
    ) == ["first"]


def test_complex_pipeline():
    assert (
        FileStream(_build_input_path("nested", "long", ".json"))
        .filter(lambda x: "a" in x.key)
        .map(lambda x: x.with_value(sum(x.value) * 10))
        .sort(DictItem.value_of, reverse=True)
        .map(lambda x: f"{str(x.value)}::{x.key}")
    ).to_list() == ["230::xza", "110::abba", "30::a"]


def test_reusing_stream():
    stream = FileStream(_build_input_path("flat", "foo", ".json"))
    assert stream._is_consumed is False

    result = stream.map(lambda x: f"{x.key}=>{x.value}").tail(1).to_tuple()
    assert result == ("qwerty=>42",)
    assert stream._is_consumed

    with pytest.raises(IllegalStateError) as e:
        stream.map(lambda x: x.value * 10).to_list()
    assert str(e.value) == "Stream object already consumed"


def test_save_marks_stream_consumed(tmp_file_dir):
    stream = FileStream(_build_input_path("flat", "foo", ".json"))
    stream.save(tmp_file_dir / "out.json")
    assert stream._is_consumed
    with pytest.raises(IllegalStateError) as e:
        stream.to_list()
    assert str(e.value) == "Stream object already consumed"


def test_terminal_closes_even_on_error():
    def boom(_):
        raise ValueError("boom")

    stream = FileStream(_build_input_path("flat", "foo", ".json"))
    with pytest.raises(ValueError, match="boom"):
        stream.for_each(boom)

    assert stream._is_consumed
    with pytest.raises(IllegalStateError):
        stream.to_list()


def test_on_close_user_handler_runs(Flag):
    flag = Flag()
    stream = FileStream(_build_input_path("flat", "foo", ".json"))
    stream.on_close(flag.flip).to_list()
    assert flag.value is True
    assert stream._is_consumed


def test_file_stream_repr_path_and_count():
    path = _build_input_path("flat", "foo", ".json")
    assert repr(FileStream(path)) == f"FileStream.of({path!r}, 2 elements)"


def test_file_stream_repr_empty_file():
    path = _build_input_path("options", "empty", ".json")
    assert repr(FileStream(path)) == f"FileStream.of({path!r}, 0 elements)"


def test_file_stream_repr_without_count_when_unsized():
    path = _build_input_path("flat", "foo", ".json")
    assert repr(FileStream(path).map(lambda x: x.key)) == f"FileStream.of({path!r})"


def test_file_stream_repr_consumed():
    path = _build_input_path("flat", "foo", ".json")
    stream = FileStream(path)
    stream.close()
    assert repr(stream) == f"FileStream.of({path!r})"


def test_file_stream_repr_does_not_consume(Flag):
    flag = Flag()
    path = _build_input_path("flat", "foo", ".json")
    stream = FileStream(path).on_close(flag.flip)

    assert repr(stream) == f"FileStream.of({path!r}, 2 elements)"
    assert stream._is_consumed is False
    assert flag.value is False
    assert stream.map(lambda x: x.key).to_list() == ["abc", "qwerty"]
    assert flag.value is True


def test_concat():
    assert (
        FileStream(_build_input_path("nested", "long", ".json"))
        .concat(FileStream(_build_input_path("flat", "foo", ".json")))
        .map(lambda x: f"{x.key}: {x.value}")
    ).to_tuple() == (
        "a: [1, 2]",
        "b: [2, 3, 4]",
        "abba: [5, 6]",
        "x: []",
        "y: [55]",
        "xza: [11, 12]",
        "z: [3]",
        "zzz: None",
        "abc: xyz",
        "qwerty: 42",
    )


def test_prepend(json_dict):
    in_memory_dict = Stream(json_dict).to_tuple()
    assert (
        FileStream(_build_input_path("nested", "long", ".json"))
        .prepend(in_memory_dict)
        .map(lambda x: f"key={x.key}, value={x.value}")
    ).to_tuple() == (
        "key=Name, value=Jennifer Smith",
        "key=Security_Number, value=7867567898",
        "key=Phone, value=555-123-4568",
        "key=Email, value=(DictItem(key='primary', value='jen123@gmail.com'),)",
        "key=Hobbies, value=['Reading', 'Sketching', 'Horse Riding']",
        "key=Job, value=None",
        "key=a, value=[1, 2]",
        "key=b, value=[2, 3, 4]",
        "key=abba, value=[5, 6]",
        "key=x, value=[]",
        "key=y, value=[55]",
        "key=xza, value=[11, 12]",
        "key=z, value=[3]",
        "key=zzz, value=None",
    )


@pytest.mark.parametrize("suffix", [".toml", ".json", ".yaml"])
def test_process(suffix):
    def check_type(x):
        match x.key:
            case "a":
                return isinstance(x.value, str)
            case "b":
                return isinstance(x.value, bool)
            case "x" | "y":
                return isinstance(x.value, Decimal)
            case _:
                return False

    assert FileStream.process(
        _build_input_path("options", "parse_float", suffix), f_read={"parse_float": Decimal}
    ).all_match(check_type)


def test_save_toml(tmp_file_dir, json_dict):
    in_memory_dict = Stream(json_dict).filter(lambda x: len(x.key) < 6).to_tuple()
    tmp_file_path = tmp_file_dir / "test.toml"
    FileStream(_build_input_path("nested", "nested", ".json")).prepend(in_memory_dict).save(
        tmp_file_path,
        null_handler=lambda x: DictItem(x.key, "Unknown") if x.value is None else x,
    )
    assert tmp_file_path.read_text() == (EXPECTED / "save" / "test.toml").read_text()


def test_save_toml_default_null_handler(tmp_file_dir, json_dict):
    in_memory_dict = Stream(json_dict).to_tuple()
    tmp_file_path = tmp_file_dir / "test_default_null_handler.toml"
    FileStream(_build_input_path("flat", "foo", ".toml")).concat(in_memory_dict).save(tmp_file_path)
    assert tmp_file_path.read_text() == (EXPECTED / "null" / "test_default_null_handler.toml").read_text()


@pytest.mark.parametrize("suffix", [".json", ".yaml", ".xml"])
def test_save(tmp_file_dir, suffix, json_dict):
    in_memory_dict = Stream(json_dict).filter(lambda x: len(x.key) < 6).to_tuple()
    file_path = f"test{suffix}"
    tmp_file_path = tmp_file_dir / file_path

    FileStream(_build_input_path("nested", "nested", ".json")).prepend(in_memory_dict).save(
        tmp_file_path,
        f_open=_prepare_f_open(suffix),
        f_write=_prepare_f_write(suffix),
    )
    assert tmp_file_path.read_text() == (EXPECTED / "save" / file_path).read_text()


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_save_handle_null(tmp_file_dir, suffix, json_dict):
    in_memory_dict = Stream(json_dict).filter(lambda x: len(x.key) < 6).to_tuple()
    file_path = f"test_null_handler{suffix}"
    tmp_file_path = tmp_file_dir / file_path

    FileStream(_build_input_path("nested", "nested", ".json")).prepend(in_memory_dict).save(
        tmp_file_path,
        f_open=_prepare_f_open(suffix),
        f_write=_prepare_f_write(suffix, wrap_root=True),
        null_handler=lambda x: DictItem(x.key, "Unknown") if x.value is None else x,
    )
    assert tmp_file_path.read_text() == (EXPECTED / "null" / file_path).read_text()


def test_save_ini(tmp_file_dir, json_dict):
    in_memory_dict = Stream(json_dict).filter(lambda x: len(x.key) < 6).to_tuple()
    tmp_file_path = tmp_file_dir / "test.ini"

    FileStream(_build_input_path("nested", "nested", ".json")).prepend(in_memory_dict).save(
        tmp_file_path,
        f_write=_prepare_f_write(".ini", wrap_root=True),
        null_handler=lambda x: DictItem(x.key, "Unknown") if x.value is None else x,
    )
    assert tmp_file_path.read_text() == (EXPECTED / "save" / "test.ini").read_text()


def test_save_custom_xml_root(tmp_file_dir, json_dict):
    file_path = "custom_root.xml"
    tmp_file_path = tmp_file_dir / file_path

    in_memory_dict = Stream(json_dict).filter(lambda x: len(x.key) < 6).to_tuple()

    FileStream(_build_input_path("nested", "nested", ".json")).prepend(in_memory_dict).save(
        tmp_file_path,
        f_write=_prepare_f_write(".xml"),
        null_handler=lambda x: DictItem(x.key, "Unknown") if x.value is None else x,
        xml_root="my-root",
    )
    assert tmp_file_path.read_text() == (EXPECTED / "save" / file_path).read_text()


def test_save_plain(tmp_file_dir):
    file_path = "lorem.txt"
    tmp_file_path = tmp_file_dir / "lorem.txt"

    fs = FileStream(str(INPUT / "plain" / "plain.txt"))
    (
        fs.map(lambda line: line.strip())
        .enumerate()
        .filter(lambda line: "x" in line[1])
        .map(lambda line: f"line_num:{line[0]}, text='{line[1]}'")
        .save(tmp_file_path)
    )
    assert tmp_file_path.read_text() == (EXPECTED / "plain" / file_path).read_text()
    assert fs._is_consumed


def test_save_raises():
    with pytest.raises(UnicodeDecodeError) as e:
        FileStream(_build_input_path("options", "awake", ".mp3")).save("./tests/resources/woke.json")
    assert str(e.value) == "'utf-8' codec can't decode byte 0xff in position 45: invalid start byte"


def test_binary_unknown_default_to_plain_raises_on_plain_fallback():
    # skip sniff so UnicodeDecodeError comes from the final plain read.
    with pytest.raises(UnicodeDecodeError):
        FileStream.process(_build_input_path("options", "awake", ".mp3"), default_to_plain=True)


def test_binary_plain_suffix_raises(tmp_file_dir):
    path = tmp_file_dir / "noise.txt"
    path.write_bytes(Path(_build_input_path("options", "awake", ".mp3")).read_bytes())
    with pytest.raises(UnicodeDecodeError):
        FileStream(path)


def test_update_plain(tmp_file_dir):
    file_path = "lorem.txt"
    tmp_file_path = tmp_file_dir / file_path
    shutil.copyfile(INPUT / "plain" / "plain.txt", tmp_file_path)
    (
        FileStream(tmp_file_path)
        .map(lambda line: line.strip())
        .enumerate()
        .filter(lambda line: "x" in line[1])
        .map(lambda line: f"line_num:{line[0]}, text='{line[1]}'")
        .save()
    )
    assert tmp_file_path.read_text() == (EXPECTED / "plain" / file_path).read_text()


def test_update_file(tmp_file_dir):
    tmp_file_path = tmp_file_dir / "updated.json"
    shutil.copyfile(_build_input_path("nested", "long", ".json"), tmp_file_path)
    (
        FileStream(tmp_file_path)
        .map(lambda x: DictItem(x.key, ", ".join((str(y) for y in x.value)) if x.value else x.value))
        .save(
            f_write=_prepare_f_write(".json"),
            null_handler=lambda x: DictItem(x.key, "Unknown") if x.value is None else x,
        )
    )
    assert tmp_file_path.read_text() == (EXPECTED / "update" / "updated.json").read_text()


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_update_filter_keys(tmp_file_dir, suffix):
    tmp_file_path = tmp_file_dir / f"foo{suffix}"
    shutil.copyfile(_build_input_path("flat", "foo", suffix), tmp_file_path)
    f_read = _prepare_f_read(suffix)
    (
        FileStream.process(tmp_file_path, f_read=f_read)
        .filter(lambda x: x.key == "abc")
        .save(
            tmp_file_path,
            f_open=_prepare_f_open(suffix),
            f_write=_prepare_f_write(suffix, wrap_root=True),
        )
    )
    assert FileStream.process(tmp_file_path, f_read=f_read).map(lambda x: x.key).to_list() == ["abc"]


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_filter_update_file(tmp_file_dir, suffix):
    file_name = f"filtered{suffix}"
    tmp_file_path = tmp_file_dir / file_name
    shutil.copyfile(_build_input_path("nested", "test", suffix), tmp_file_path)
    (
        FileStream.process(tmp_file_path, f_read=_prepare_f_read(suffix))
        .filter(lambda x: isinstance(x.value, str))
        .reverse(comparator=lambda x: x.key)
        .save(f_write=_prepare_f_write(suffix, wrap_root=True))
    )
    assert tmp_file_path.read_text() == (EXPECTED / "update" / file_name).read_text()


@pytest.mark.parametrize("suffix", MAPPINGS)
def test_round_trip_mapping(tmp_file_dir, suffix):
    src = _build_input_path("flat", "foo", suffix)
    tmp = tmp_file_dir / f"round{suffix}"

    FileStream(src).save(tmp, f_open=_prepare_f_open(suffix), f_write=_prepare_f_write(suffix))
    assert (
        FileStream(tmp).map(lambda x: (x.key, str(x.value))).to_list()
        == FileStream(src).map(lambda x: (x.key, str(x.value))).to_list()
    )


@pytest.mark.parametrize("suffix", [".json", ".yaml", ".toml"])
def test_round_trip_unicode(tmp_file_dir, suffix):
    src = _build_input_path("options", "unicode", suffix)
    tmp = tmp_file_dir / f"unicode{suffix}"

    FileStream(src).save(tmp, f_open=_prepare_f_open(suffix), f_write=_prepare_f_write(suffix))
    assert FileStream(tmp).to_dict() == FileStream(src).to_dict()


def test_round_trip_csv(tmp_file_dir):
    src = str(INPUT / "dsv" / "bar.csv")
    tmp = tmp_file_dir / "round.csv"
    FileStream(src).save(tmp)
    assert FileStream(tmp).to_list() == FileStream(src).to_list()


def test_round_trip_plain(tmp_file_dir):
    src = str(INPUT / "plain" / "plain.txt")
    tmp = tmp_file_dir / "round.txt"
    FileStream(src).map(lambda x: x.strip()).save(tmp)
    assert (
        FileStream(tmp).map(lambda x: x.strip()).to_list()
        == FileStream(src).map(lambda x: x.strip()).to_list()
    )


@pytest.mark.parametrize("suffix", DSVS)
def test_save_csv(tmp_file_dir, suffix):
    file_path = f"test{suffix}"
    tmp_file_path = tmp_file_dir / file_path
    FileStream(str(INPUT / "dsv" / "bar.csv")).save(tmp_file_path)
    assert tmp_file_path.read_text() == (EXPECTED / "save" / file_path).read_text()


def test_row_as_dict():
    row = {"a": "1"}
    assert FileStream._row_as_dict(row) is row
    assert FileStream._row_as_dict(UserDict(row)) == row
    assert FileStream._row_as_dict((DictItem("a", "1"), DictItem("b", "2"))) == {"a": "1", "b": "2"}


def test_save_convert_to_csv(tmp_file_dir):
    tmp_file_path = tmp_file_dir / "converted.csv"
    (
        FileStream(_build_input_path("options", "convertable", ".json"))
        .filter(
            lambda x: (
                (
                    Stream(x.value)
                    .find_first(lambda y: y.key == "name" and y.value == "Snake")
                    .or_else_get(lambda: None)
                )
                is None
            )
        )
        .map(lambda x: x.value)
        .save(tmp_file_path)
    )
    assert tmp_file_path.read_text() == (EXPECTED / "convert" / "converted.csv").read_text()


def test_save_to_csv_with_null_handler(tmp_file_dir):
    def _null_handler(dict_obj):
        return Stream(dict_obj).to_dict(lambda x: DictItem(x.key, x.value or "N/A"))

    tmp_file_path = tmp_file_dir / "converted_null.csv"
    (
        FileStream(_build_input_path("options", "convertable", ".json"))
        .filter(
            lambda x: (
                Stream(x.value)
                .find_first(lambda y: y.key == "name" and y.value == "Snake")
                .or_else_get(lambda: None)
            )
        )
        .map(lambda x: x.value)
        .save(tmp_file_path, null_handler=_null_handler)
    )
    assert tmp_file_path.read_text() == (EXPECTED / "convert" / "converted_null.csv").read_text()


def test_save_empty_csv(tmp_file_dir):
    tmp_file_path = tmp_file_dir / "dead.csv"
    shutil.copyfile(INPUT / "dsv" / "bar.csv", tmp_file_path)
    stream = FileStream(tmp_file_path)
    stream._iterable = tuple()
    stream.save()
    assert tmp_file_path.read_text() == (EXPECTED / "update" / "empty.csv").read_text()


def test_update_csv(tmp_file_dir):
    tmp_file_path = tmp_file_dir / "updated.csv"
    shutil.copyfile(INPUT / "dsv" / "editable.csv", tmp_file_path)
    (
        FileStream(tmp_file_path)
        .map(lambda x: Stream(x).to_dict(lambda y: DictItem(y.key, y.value or "Unknown")))
        .save(tmp_file_path)
    )
    assert tmp_file_path.read_text() == (EXPECTED / "update" / "updated.csv").read_text()


def test_update_fails(tmp_file_dir):
    err_msg = "Ooops Mr. White..."

    def _err_raiser(_):
        raise IOError(err_msg)

    tmp_file_path = tmp_file_dir / "fail.csv"
    shutil.copyfile(INPUT / "dsv" / "editable.csv", tmp_file_path)
    with pytest.raises(IOError, match=err_msg):
        FileStream(tmp_file_path).save(tmp_file_path, null_handler=_err_raiser)
    assert tmp_file_path.read_text() == (INPUT / "dsv" / "editable.csv").read_text()


def test_combine_files_into_csv(tmp_file_dir):
    tmp_file_path = tmp_file_dir / "merged.csv"
    shutil.copyfile(INPUT / "dsv" / "combine.csv", tmp_file_path)
    (
        FileStream(tmp_file_path)
        .concat(
            FileStream(_build_input_path("options", "convertable", ".json"))
            .filter(
                lambda x: (
                    (
                        Stream(x.value)
                        .find_first(lambda y: y.key == "name" and y.value != "Snake")
                        .or_else_get(lambda: None)
                    )
                    is not None
                )
            )
            .map(lambda x: x.value)
        )
        .map(lambda x: Stream(x).to_dict(lambda y: DictItem(y.key, y.value or "N/A")))
        .save(tmp_file_path)
    )
    assert tmp_file_path.read_text() == (EXPECTED / "convert" / "merged.csv").read_text()


@pytest.mark.parametrize("suffix", [".json", ".yaml"])
def test_convert_csv_to_mapping(tmp_file_dir, suffix):
    tmp_file_path = tmp_file_dir / f"bar{suffix}"
    FileStream(str(INPUT / "dsv" / "bar.csv")).map(lambda r: DictItem(r["fizz"], {"buzz": r["buzz"]})).save(
        tmp_file_path, f_write=_prepare_f_write(suffix)
    )
    assert tmp_file_path.read_text() == (EXPECTED / "convert" / f"bar{suffix}").read_text()


def test_save_mapping_to_plain(tmp_file_dir, json_dict):
    in_memory_dict = Stream(json_dict).filter(lambda x: len(x.key) < 6).to_tuple()
    file_path = "dict_2_plain.txt"
    tmp_file_path = tmp_file_dir / file_path

    FileStream(_build_input_path("nested", "nested", ".json")).prepend(in_memory_dict).map(
        lambda x: f"{x._key}: {x._value}"
    ).save(tmp_file_path)
    assert tmp_file_path.read_text() == (EXPECTED / "plain" / file_path).read_text()


def test_append_to_plain(tmp_file_dir):
    file_path = "append_map.txt"
    tmp_file_path = tmp_file_dir / file_path
    shutil.copyfile(INPUT / "plain" / "plain_dict.txt", tmp_file_path)
    (
        FileStream(tmp_file_path)
        .map(lambda line: line.strip())
        .enumerate()
        .filter(lambda line: "ne" in line[1])
        .map(lambda line: f"line_num:{line[0]}, text='{line[1]}'")
        .save(f_open={"mode": "a"})
    )
    assert tmp_file_path.read_text() == (EXPECTED / "plain" / file_path).read_text()


def test_append_to_missing_destination_creates_file(tmp_file_dir):
    src = str(INPUT / "plain" / "plain.txt")
    dst = tmp_file_dir / "brand_new.txt"
    assert not dst.exists()

    (
        FileStream(src)
        .map(lambda line: line.strip())
        .filter(lambda line: "x" in line)
        .save(dst, f_open={"mode": "a"})
    )

    assert dst.exists()
    expected = FileStream(src).map(lambda line: line.strip()).filter(lambda line: "x" in line).to_string("\n")
    assert dst.read_text() == expected


def test_plain_text_header_footer(tmp_file_dir):
    file_path = "foo.txt"
    tmp_file_path = tmp_file_dir / file_path
    shutil.copyfile(INPUT / "plain" / "plain.txt", tmp_file_path)
    (
        FileStream(tmp_file_path)
        .map(lambda line: line.strip())
        .enumerate()
        .filter(lambda line: line[0] == 3)
        .map(lambda line: f"{line[0]}: {line[1]}")
        .save(
            f_open={"mode": "a"},
            f_write={"header": "\nHeader\n", "footer": "\nFooter\n"},
        )
    )
    assert tmp_file_path.read_text() == (EXPECTED / "plain" / file_path).read_text()


@pytest.mark.parametrize("suffix", [".json", ".yaml", ".toml"])
def test_read_empty_mapping(suffix):
    assert FileStream(_build_input_path("options", "empty", suffix)).to_list() == []


@pytest.mark.parametrize("suffix", [".json", ".yaml"])
def test_read_top_level_array(suffix):
    rows = FileStream(_build_input_path("options", "array", suffix)).to_list()
    assert rows == [
        {"name": "Ada", "id": 1},
        {"name": "Grace", "id": 2},
    ]
    assert all(isinstance(row, dict) for row in rows)


@pytest.mark.parametrize("suffix", [".json", ".yaml"])
def test_top_level_array_query(suffix):
    assert FileStream(_build_input_path("options", "array", suffix)).map(
        lambda row: row["name"]
    ).to_list() == [
        "Ada",
        "Grace",
    ]


@pytest.mark.parametrize("suffix", [".json", ".yaml"])
def test_read_empty_top_level_array(suffix):
    assert FileStream(_build_input_path("options", "empty_array", suffix)).to_list() == []


@pytest.mark.parametrize("suffix", [".json", ".yaml"])
def test_top_level_array_round_trip(tmp_file_dir, suffix):
    src = _build_input_path("options", "array", suffix)
    out = tmp_file_dir / f"array_out{suffix}"
    FileStream(src).save(out, materialize="list")

    assert FileStream(out).to_list() == FileStream(src).to_list()


def test_read_empty_xml_raises():
    with pytest.raises(NoneTypeError):
        FileStream(_build_input_path("options", "empty", ".xml")).to_list()


def test_read_empty_csv():
    assert FileStream(_build_input_path("options", "empty", ".csv")).to_list() == []


def test_read_empty_plain():
    assert FileStream(str(INPUT / "plain" / "empty.txt")).to_list() == []


def test_save_empty_json(tmp_file_dir):
    tmp = tmp_file_dir / "empty.json"
    FileStream(_build_input_path("options", "empty", ".json")).save(tmp)
    assert tmp.read_text() == (EXPECTED / "save" / "empty.json").read_text()


@pytest.mark.parametrize(
    "suffix, keys",
    [
        (".json", ["名前", "café"]),
        (".yaml", ["名前", "café"]),
        (".toml", ["名前", "café"]),
        (".xml", ["name", "cafe"]),
    ],
)
def test_read_unicode(suffix, keys):
    assert FileStream(_build_input_path("options", "unicode", suffix)).map(lambda x: x.key).to_list() == keys


@pytest.mark.parametrize(
    "suffix, expected",
    [
        (".json", ["{not valid\n"]),
        (".yaml", ["[[invalid\n"]),
        (".xml", ["not xml at all\n"]),
        (".toml", ["= invalid\n"]),
        (".ini", ["[broken\n", "no closing\n"]),
    ],
)
def test_malformed_default_to_plain(suffix, expected):
    path = _build_input_path("options", "malformed", suffix)
    assert FileStream.process(path, default_to_plain=True).to_list() == expected


@pytest.mark.parametrize(
    "suffix, error",
    [
        (".json", json.JSONDecodeError),
        (".yaml", yaml.YAMLError),
        (".xml", ExpatError),
        (".toml", tomllib.TOMLDecodeError),
        (".ini", configparser.Error),
    ],
)
def test_malformed_raises(suffix, error):
    with pytest.raises(error):
        FileStream(_build_input_path("options", "malformed", suffix))


@pytest.mark.parametrize("content", ["", "\n", "# note\n"])
@pytest.mark.parametrize("suffix, error", [(".json", json.JSONDecodeError), (".xml", ExpatError)])
def test_blank_file_raises_if_not_valid(tmp_file_dir, suffix, error, content):
    path = tmp_file_dir / f"blank{suffix}"
    path.write_text(content)
    with pytest.raises(error):
        FileStream(path)


@pytest.mark.parametrize("content", ["", "\n", "# note\n"])
@pytest.mark.parametrize("suffix", [".toml", ".yaml", ".ini"])
def test_blank_file_is_empty_if_valid(tmp_file_dir, suffix, content):
    path = tmp_file_dir / f"blank{suffix}"
    path.write_text(content)
    assert FileStream(path).to_list() == []
    FileStream(path).concat({"a": {"b": "c"}}).save()
    assert FileStream(path).to_dict() == {"a": {"b": "c"}}


def test_blank_yaml_with_parse_float(tmp_file_dir):
    path = tmp_file_dir / "blank_float.yaml"
    path.write_text("")
    assert FileStream.process(path, f_read={"parse_float": Decimal}).to_list() == []


def test_ini_duplicates_default_to_plain(tmp_file_dir):
    path = tmp_file_dir / "duplicates.ini"
    path.write_text("[a]\nb=1\nb=2\n")
    with pytest.raises(configparser.DuplicateOptionError):
        FileStream(path)
    assert FileStream.process(path, default_to_plain=True).to_list() == ["[a]\n", "b=1\n", "b=2\n"]


def test_dsv_csv_error(tmp_file_dir):
    class Strict(csv.excel):
        strict = True

    path = tmp_file_dir / "bad.csv"
    path.write_text('a,b\n"unclosed,2\n')
    with pytest.raises(csv.Error):
        FileStream.process(path, f_read={"dialect": Strict})
    assert FileStream.process(path, f_read={"dialect": Strict}, default_to_plain=True).to_list() == [
        "a,b\n",
        '"unclosed,2\n',
    ]


def test_known_extension_is_not_sniffed(tmp_file_dir):
    path = tmp_file_dir / "mislabeled.toml"
    path.write_text(Path(_build_input_path("flat", "foo", ".json")).read_text())

    with pytest.raises(tomllib.TOMLDecodeError):
        FileStream(path)
    assert FileStream.process(path, format="json").map(lambda x: f"{x.key}=>{x.value}").to_tuple() == (
        "abc=>xyz",
        "qwerty=>42",
    )


def test_sniff_unknown_extension_recovers_xml(tmp_file_dir):
    path = tmp_file_dir / "image.svg"
    path.write_bytes(Path(_build_input_path("flat", "foo", ".xml")).read_bytes())

    assert FileStream(path).map(lambda x: f"{x.key}=>{x.value}").to_tuple() == (
        "abc=>xyz",
        "qwerty=>42",
    )


def test_default_to_plain_skips_sniff(tmp_file_dir):
    path = tmp_file_dir / "mislabeled.toml"
    path.write_text(Path(_build_input_path("flat", "foo", ".json")).read_text())

    assert FileStream.process(path, default_to_plain=True).to_list() == [
        "{\n",
        '  "abc": "xyz",\n',
        '  "qwerty": 42\n',
        "}",
    ]


def test_sniff_unknown_extension_recovers_json(tmp_file_dir):
    path = tmp_file_dir / "data.bin"
    path.write_text(Path(_build_input_path("flat", "foo", ".json")).read_text())

    assert FileStream(path).map(lambda x: f"{x.key}=>{x.value}").to_tuple() == (
        "abc=>xyz",
        "qwerty=>42",
    )


def test_unknown_extension_default_to_plain_skips_sniff(tmp_file_dir):
    path = tmp_file_dir / "data.bin"
    path.write_text(Path(_build_input_path("flat", "foo", ".json")).read_text())

    assert FileStream.process(path, default_to_plain=True).to_list() == [
        "{\n",
        '  "abc": "xyz",\n',
        '  "qwerty": 42\n',
        "}",
    ]


def test_unknown_extension_plain_text_still_works_after_failed_sniff():
    assert FileStream(str(INPUT / "plain" / "plain.txt")).map(lambda x: x.strip()).filter(
        lambda line: line.startswith("Lorem")
    ).to_list() == ["Lorem ipsum dolor sit amet, consectetur adipisicing elit,"]


@pytest.mark.parametrize("fmt", ["yaml", ".yaml", "yml", ".YML"])
def test_format_override_parses_yaml_in_env_file(tmp_file_dir, fmt):
    path = tmp_file_dir / "app.env"
    path.write_text(Path(_build_input_path("flat", "foo", ".yaml")).read_text())

    assert FileStream.process(path, format=fmt).map(lambda x: f"{x.key}=>{x.value}").to_tuple() == (
        "abc=>xyz",
        "qwerty=>42",
    )


@pytest.mark.parametrize("suffix", [".env", ".conf", ".config", ".properties"])
def test_conf_like_suffixes_read_as_plain(tmp_file_dir, suffix):
    path = tmp_file_dir / f"app{suffix}"
    path.write_text(Path(_build_input_path("flat", "foo", ".json")).read_text())
    assert FileStream(path).to_list() == [
        "{\n",
        '  "abc": "xyz",\n',
        '  "qwerty": 42\n',
        "}",
    ]


def test_env_yaml_without_format_stays_plain(tmp_file_dir):
    path = tmp_file_dir / "app.env"
    path.write_text("abc: xyz\nqwerty: 42\n")
    assert FileStream(path).to_list() == ["abc: xyz\n", "qwerty: 42\n"]


def test_format_override_skips_sniff(tmp_file_dir):
    # JSON content under .toml - forcing plain must not sniff back to JSON
    path = tmp_file_dir / "mislabeled.toml"
    path.write_text(Path(_build_input_path("flat", "foo", ".json")).read_text())

    assert FileStream.process(path, format="txt").to_list() == [
        "{\n",
        '  "abc": "xyz",\n',
        '  "qwerty": 42\n',
        "}",
    ]


def test_format_override_raises_on_parse_failure(tmp_file_dir):
    path = tmp_file_dir / "not.json"
    path.write_text("not json\n")
    with pytest.raises(json.JSONDecodeError):
        FileStream.process(path, format="json")


def test_format_override_default_to_plain_on_failure(tmp_file_dir):
    path = tmp_file_dir / "not.json"
    path.write_text("not json\n")
    assert FileStream.process(path, format="json", default_to_plain=True).to_list() == ["not json\n"]


def test_format_override_does_not_sniff_on_failure(tmp_file_dir):
    # JSON-looking content under forced toml: must raise, not sniff back to JSON
    path = tmp_file_dir / "mislabeled.env"
    path.write_text(Path(_build_input_path("flat", "foo", ".json")).read_text())
    with pytest.raises(tomllib.TOMLDecodeError):
        FileStream.process(path, format="toml")


def test_ini_not_sniffed_for_unknown_extension(tmp_file_dir):
    # ini is not in SNIFF_FORMATS -> wrong-ext INI falls through to plain
    src = Path(_build_input_path("flat", "foo", ".ini"))
    path = tmp_file_dir / "data.bin"
    path.write_text(src.read_text())
    assert FileStream(path).to_list() == src.read_text().splitlines(keepends=True)


def test_format_invalid_raises():
    with pytest.raises(UnsupportedFormatError, match="Unsupported format"):
        FileStream.process(_build_input_path("flat", "foo", ".json"), format="nope")


@pytest.mark.parametrize("fmt", ["", "   ", 42])
def test_format_empty_or_non_string_raises(fmt):
    with pytest.raises(UnsupportedFormatError, match="Invalid format"):
        FileStream.process(_build_input_path("flat", "foo", ".json"), format=fmt)


def test_dsv_custom_delimiter(tmp_file_dir):
    src = INPUT / "dsv" / "bar.csv"
    tmp = tmp_file_dir / "piped.csv"
    FileStream(str(src)).save(tmp, f_write={"delimiter": "|"})
    assert FileStream.process(tmp, f_read={"delimiter": "|"}).map(
        lambda x: f"{x['fizz']}:{x['buzz']}"
    ).to_list() == ["42:45", "aaa:bbb"]


def test_atomic_write_successful_replace_leaves_no_temp(tmp_file_dir):
    source_path = tmp_file_dir / "atomic_ok.json"
    shutil.copyfile(_build_input_path("flat", "foo", ".json"), source_path)

    FileStream(source_path).save()

    assert source_path.exists()
    assert _find_atomic_tmps(source_path) == []


def test_save_leaves_unrelated_tmp_sibling(tmp_file_dir):
    source_path = tmp_file_dir / "stale_tmp_source.json"
    shutil.copyfile(_build_input_path("flat", "foo", ".json"), source_path)

    sibling = Path(f"{source_path}.tmp")
    sibling.write_text("stale tmp content")

    FileStream(source_path).save()

    assert sibling.exists()
    assert sibling.read_text() == "stale tmp content"
    assert _find_atomic_tmps(source_path) == []


def test_atomic_write_cleanup_on_serialization_error(tmp_file_dir):
    class NotSerializable:
        pass

    source_path = tmp_file_dir / "serialize_fail.json"
    shutil.copyfile(_build_input_path("flat", "foo", ".json"), source_path)
    original = source_path.read_text()

    fs = FileStream(source_path)
    fs._iterable = (DictItem("key", NotSerializable()),)

    with pytest.raises(TypeError):
        fs.save()

    assert _find_atomic_tmps(source_path) == []
    assert source_path.read_text() == original


@pytest.mark.parametrize("mode", ["a", "at", "a+"])
def test_append_modes_keep_content(tmp_file_dir, mode):
    path = tmp_file_dir / "append.txt"
    path.write_text("old\n")
    FileStream(path).map(lambda _: "new").save(f_open={"mode": mode})
    assert path.read_text() == "old\nnew"


@pytest.mark.parametrize("mode", ["r+", "x"])
def test_save_unsupported_mode_raises(tmp_file_dir, mode):
    path = tmp_file_dir / "mode.txt"
    path.write_text("old")
    with pytest.raises(ValueError, match="Unsupported mode for saving"):
        FileStream(path).save(f_open={"mode": mode})
    assert path.read_text() == "old"


@pytest.mark.parametrize("suffix", [".json", ".xml", ".pickle", ".pkl"])
def test_append_raises_if_format_does_not_support_it(tmp_file_dir, suffix):
    # e.g. appending to JSON would give {"a": 1}{"b": 2}, which cannot be read back
    path = tmp_file_dir / f"append{suffix}"
    FileStream(_build_input_path("flat", "foo", ".json")).save(path)
    original = path.read_bytes()
    with pytest.raises(ValueError, match="Cannot append"):
        FileStream(path).save(f_open={"mode": "a"})
    assert path.read_bytes() == original


def test_append_to_csv_writes_header_once(tmp_file_dir):
    src = tmp_file_dir / "rows.csv"
    src.write_text("a,b\n1,2\n")
    dst = tmp_file_dir / "all_rows.csv"
    for _ in range(2):
        FileStream(src).save(dst, f_open={"mode": "a"})
    assert dst.read_text() == "a,b\n1,2\n1,2\n"


@pytest.mark.parametrize("content", ["a\n\nb\n", "a\nb", ""])
def test_update_plain_keeps_line_breaks(tmp_file_dir, content):
    path = tmp_file_dir / "lines.txt"
    path.write_text(content)
    FileStream(path).save()
    assert path.read_text() == content


def test_save_plain_custom_delimiter(tmp_file_dir):
    path = tmp_file_dir / "delimiter.txt"
    path.write_text("a\nb\nc\n")
    FileStream(path).map(str.strip).save(f_write={"delimiter": " | "})
    assert path.read_text() == "a | b | c"


@pytest.mark.parametrize("explicit_path", [False, True])
def test_update_unknown_extension_keeps_format(tmp_file_dir, explicit_path):
    path = tmp_file_dir / "data.foo"
    path.write_text('{"a": 1}')
    FileStream(path).concat({"b": 2}).save(str(path) if explicit_path else None)
    assert path.read_text() == '{"a": 1, "b": 2}'


@pytest.mark.parametrize("content", ["", "# note\n"])
def test_blank_or_comment_only_text_is_not_toml(tmp_file_dir, content):
    path = tmp_file_dir / "notes.foo"
    path.write_text(content)
    FileStream(path).concat(["new"]).save()
    assert path.read_text() == f"{content}new"


def test_update_keeps_forced_format(tmp_file_dir):
    path = tmp_file_dir / "app.env"
    path.write_text("a: 1\n")
    FileStream.process(path, format="yaml").save()
    assert path.read_text() == "a: 1\n"


def test_uppercase_extensions(tmp_file_dir):
    path = tmp_file_dir / "DATA.JSON"
    path.write_text('{"a": 1}')
    FileStream(path).save()
    assert path.read_text() == '{"a": 1}'

    path = tmp_file_dir / "ROWS.CSV"
    path.write_text("a,b\n1,2\n")
    FileStream(path).save()
    assert FileStream(path).to_list() == [{"a": "1", "b": "2"}]


@pytest.mark.parametrize("mode", [0o600, 0o644, 0o755])
def test_save_keeps_permissions(tmp_file_dir, mode):
    path = tmp_file_dir / "perm.json"
    path.write_text('{"a": 1}')
    path.chmod(mode)
    FileStream(path).save()
    assert path.stat().st_mode & 0o777 == mode


def test_save_new_file_has_default_permissions(tmp_file_dir):
    regular = tmp_file_dir / "regular.json"
    regular.write_text('{"a": 1}')
    path = tmp_file_dir / "new.json"
    FileStream(regular).save(path)
    assert path.stat().st_mode == regular.stat().st_mode


def test_save_to_readonly_file_raises(tmp_file_dir, monkeypatch):
    path = tmp_file_dir / "read_only.json"
    path.write_text('{"a": 1}')
    # chmod is not enough when tests run as root
    monkeypatch.setattr(os, "access", lambda *_: False)
    with pytest.raises(PermissionError, match="is read-only"):
        FileStream(path).concat({"b": 2}).save()
    assert path.read_text() == '{"a": 1}'


def test_save_to_special_file_raises(tmp_file_dir):
    path = tmp_file_dir / "pipe"
    os.mkfifo(path)
    with pytest.raises(ValueError, match="is not a regular file"):
        FileStream(_build_input_path("flat", "foo", ".json")).save(path)
    assert path.is_fifo()


def test_save_follows_symlink(tmp_file_dir):
    target = tmp_file_dir / "target.json"
    target.write_text('{"a": 1}')
    link = tmp_file_dir / "link.json"
    link.symlink_to(target.name)
    FileStream(link).concat({"b": 2}).save()
    assert link.is_symlink()
    assert target.read_text() == '{"a": 1, "b": 2}'


def test_yaml_tuple_round_trip(tmp_file_dir):
    path = tmp_file_dir / "tuple.yaml"
    FileStream(_build_input_path("flat", "foo", ".json")).map(lambda x: x.key).save(path, materialize="tuple")
    assert FileStream(path).to_list() == ["abc", "qwerty"]


def test_yaml_unsupported_type_raises(tmp_file_dir):
    path = tmp_file_dir / "decimal.yaml"
    path.write_text("a: 1.5\n")
    with pytest.raises(yaml.YAMLError):
        FileStream.process(path, f_read={"parse_float": Decimal}).save()
    assert path.read_text() == "a: 1.5\n"


@pytest.mark.parametrize("f_write, expected", [({}, "b: 1\na: 2\n"), ({"sort_keys": True}, "a: 2\nb: 1\n")])
def test_yaml_key_order(tmp_file_dir, f_write, expected):
    path = tmp_file_dir / "order.yaml"
    path.write_text("b: 1\na: 2\n")
    FileStream(path).save(f_write=f_write)
    assert path.read_text() == expected


@pytest.mark.parametrize("f_open", [{"encoding": "utf-8"}, {"errors": "strict"}, {"newline": ""}])
def test_text_options_fall_back_to_plain(tmp_file_dir, f_open):
    path = tmp_file_dir / "notes.foo"
    path.write_text("some text\n")
    assert FileStream.process(path, f_open=f_open).to_list() == ["some text\n"]


def test_text_options_still_sniff_json(tmp_file_dir):
    path = tmp_file_dir / "data.foo"
    path.write_text('{"a": 1}')
    assert FileStream.process(path, f_open={"encoding": "utf-8"}).to_dict() == {"a": 1}


def test_read_xml_text_only_root(tmp_file_dir):
    path = tmp_file_dir / "text.xml"
    path.write_text("<a>hey</a>")
    assert FileStream(path).to_list() == ["hey"]


def test_plain_null_handler(tmp_file_dir):
    path = tmp_file_dir / "nulls.txt"
    FileStream(_build_input_path("flat", "foo", ".json")).map(lambda x: None).save(
        path, null_handler=lambda x: "N/A" if x is None else x
    )
    assert path.read_text() == "N/A\nN/A"


def test_save_toml_from_tuples(tmp_file_dir):
    src = tmp_file_dir / "nulls.json"
    src.write_text('{"a": 1, "b": null}')
    path = tmp_file_dir / "tuples.toml"
    FileStream(src).map(lambda x: (x.key, x.value)).save(path)
    assert FileStream(path).to_dict() == {"a": 1, "b": "N/A"}


@pytest.mark.parametrize(
    "null_handler, expected",
    [
        (None, {"a": "N/A", "b": {"c": "N/A", "d": [1, "N/A", {"e": "N/A"}]}}),
        (
            DictItem.replace_null("x", recursive=True),
            {"a": "x", "b": {"c": "x", "d": [1, "x", {"e": "x"}]}},
        ),
    ],
)
def test_save_toml_nested_nulls(tmp_file_dir, null_handler, expected):
    src = tmp_file_dir / "nested_nulls.json"
    src.write_text('{"a": null, "b": {"c": null, "d": [1, null, {"e": null}]}}')
    path = tmp_file_dir / "nested_nulls.toml"
    FileStream(src).save(path, null_handler=null_handler)
    assert FileStream(path).to_dict() == expected


def test_save_toml_nested_null_left_by_handler_raises(tmp_file_dir):
    src = tmp_file_dir / "nested_null.json"
    src.write_text('{"b": {"c": null}}')
    path = tmp_file_dir / "nested_null.toml"
    with pytest.raises(TypeError, match="not TOML serializable"):
        FileStream(src).save(path, null_handler=DictItem.replace_null("x"))
    assert not path.exists()


def test_save_toml_raw_dict(tmp_file_dir):
    src = tmp_file_dir / "rows.json"
    src.write_text('[{"a": 1}]')
    path = tmp_file_dir / "raw.toml"
    FileStream(src).save(path, materialize="raw")
    assert FileStream(path).to_dict() == {"a": 1}


def test_process_unknown_option_raises():
    with pytest.raises(TypeError, match=r"Unknown options: \['parse_float'\], use 'f_read'"):
        FileStream.process(_build_input_path("flat", "foo", ".json"), parse_float=Decimal)


def test_save_unknown_option_raises(tmp_file_dir):
    path = tmp_file_dir / "unknown_option.xml"
    with pytest.raises(TypeError, match=r"Unknown options: \['xmlroot'\], use 'f_write'"):
        FileStream(_build_input_path("flat", "foo", ".json")).save(path, xmlroot="my-root")
    assert not path.exists()


def test_options_of_other_formats_are_ignored(tmp_file_dir):
    path = tmp_file_dir / "other_options.json"
    src = _build_input_path("flat", "foo", ".json")
    FileStream.process(src, include_root=True).save(path, xml_root="my-root")
    assert FileStream(path).to_dict() == FileStream(src).to_dict()


def test_save_plain_unknown_f_write_option_raises(tmp_file_dir):
    path = tmp_file_dir / "unknown_option.txt"
    with pytest.raises(TypeError, match=r"Unknown options: \['delimeter'\], plain text accepts"):
        FileStream(_build_input_path("plain", "plain", ".txt")).save(path, f_write={"delimeter": " | "})
    assert not path.exists()


def test_pickle_dict_round_trip(tmp_file_dir):
    src = tmp_file_dir / "dict.pickle"
    data = {"abc": "xyz", "qwerty": 42}
    src.write_bytes(pickle.dumps(data))
    assert FileStream(src).to_dict() == data

    out = tmp_file_dir / "dict_out.pickle"
    FileStream(src).save(out)
    assert FileStream(out).to_dict() == data


@pytest.mark.parametrize(
    "data",
    [{}, {"nested": {"x": 1}}, [], [1, 2], (1, 2)],
)
def test_pickle_load(tmp_file_dir, data):
    src = tmp_file_dir / "data.pickle"
    src.write_bytes(pickle.dumps(data))
    loaded = FileStream(src)
    match data:
        case dict():
            assert loaded.to_dict() == data
        case list():
            assert loaded.to_list() == data
        case tuple():
            assert loaded.to_list() == list(data)


def test_pickle_inplace_null_and_protocol(tmp_file_dir):
    path = tmp_file_dir / "data.pickle"
    path.write_bytes(pickle.dumps({"a": 1, "b": None}))
    FileStream(path).save(
        null_handler=lambda x: DictItem(x.key, "N/A") if x.value is None else x,
        f_write={"protocol": pickle.HIGHEST_PROTOCOL},
    )
    assert FileStream(path).to_dict() == {"a": 1, "b": "N/A"}


def test_pickle_empty_file(tmp_file_dir):
    src = tmp_file_dir / "empty.pickle"
    src.write_bytes(b"")
    with pytest.raises(EOFError):
        FileStream(src)
    assert FileStream.process(src, default_to_plain=True).to_list() == []


def test_pickle_malformed(tmp_file_dir):
    src = tmp_file_dir / "bad.pickle"
    src.write_bytes(b"not-a-pickle")
    with pytest.raises(pickle.UnpicklingError):
        FileStream(src)
    assert FileStream.process(src, default_to_plain=True).to_list() == ["not-a-pickle"]


@pytest.mark.parametrize(
    "build, materialize, payload",
    [
        (
            lambda: FileStream(_build_input_path("flat", "foo", ".json")).map(lambda x: (x.key, x.value)),
            "list",
            [("abc", "xyz"), ("qwerty", 42)],
        ),
        (
            lambda: FileStream(_build_input_path("flat", "foo", ".json")).map(lambda x: x.key),
            "tuple",
            ("abc", "qwerty"),
        ),
        (
            lambda: (
                FileStream(_build_input_path("flat", "foo", ".json"))
                .filter(lambda x: x.key == "abc")
                .map(lambda x: x.value)
            ),
            "raw",
            "xyz",
        ),
        (
            lambda: FileStream(_build_input_path("flat", "foo", ".json")),
            lambda s: {item.key.upper(): item.value for item in s.iterable},
            {"ABC": "xyz", "QWERTY": 42},
        ),
    ],
)
def test_pickle_materialize(tmp_file_dir, build, materialize, payload):
    out = tmp_file_dir / "out.pickle"
    build().save(out, materialize=materialize)
    assert pickle.loads(out.read_bytes()) == payload

    loaded = FileStream(out)
    match payload:
        case dict():
            assert loaded.to_dict() == payload
        case list():
            assert loaded.to_list() == payload
        case tuple():
            assert loaded.to_list() == list(payload)
        case _:
            assert loaded.to_list() == [payload]  # wrap_scalars


@pytest.mark.parametrize(
    "materialize, match",
    [
        ("raw", "materialize='raw' requires exactly 1 element"),
        ("set", "Unsupported materialize"),
    ],
)
def test_materialize_errors(tmp_file_dir, materialize, match):
    with pytest.raises(ValueError, match=match):
        FileStream(_build_input_path("flat", "foo", ".json")).save(
            tmp_file_dir / "bad.pickle", materialize=materialize
        )


def test_json_materialize_list(tmp_file_dir):
    out = tmp_file_dir / "list.json"
    FileStream(_build_input_path("flat", "foo", ".json")).map(lambda x: x.key).save(out, materialize="list")
    assert json.loads(out.read_text()) == ["abc", "qwerty"]


@pytest.mark.parametrize(
    "suffix, write",
    [
        (".json", lambda p, v: p.write_text(json.dumps(v))),
        (".yaml", lambda p, v: p.write_text(yaml.dump(v))),
        (".pickle", lambda p, v: p.write_bytes(pickle.dumps(v))),
    ],
)
@pytest.mark.parametrize("value", ["hi", 42, None])
def test_wrap_scalars(tmp_file_dir, suffix, write, value):
    path = tmp_file_dir / f"scalar{suffix}"
    write(path, value)
    assert FileStream(path).to_list() == [value]


def _prepare_f_read(suffix, **kwargs):
    if suffix in {".ini", ".cfg"}:
        return {
            "merge_defaults": False,
            "nest_sections": True,
            "split_lists": True,
            "unwrap_root": True,
            **kwargs,
        }
    return kwargs


def _prepare_f_open(suffix):
    return {} if suffix in {".ini", ".cfg", ".toml"} else {"encoding": "utf-8"}


def _prepare_f_write(suffix, wrap_root=False, **kwargs):
    match suffix:
        case ".toml":
            return kwargs
        case ".ini" | ".cfg":
            return {"wrap_root": True, **kwargs} if wrap_root else kwargs
        case ".xml":
            return {"indent": 4, **kwargs}
        case _:
            return {"indent": 2, **kwargs}


def _build_input_path(subdir, name, suffix):
    return str(INPUT / subdir / f"{name}{suffix}")


def _find_atomic_tmps(path):
    return list(path.parent.glob(f".{path.name}*.tmp"))
