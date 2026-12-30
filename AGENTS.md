# AGENTS.md — understanding Pyrio

This file is for agents that use Pyrio in another project or work on Pyrio itself.

## Identity

| | |
|--|--|
| Package | `pyrio` (Python 3.12+) |
| Install | `pip install pyrio`, or `pip install pyrio[fs]` for files |
| Architecture | [ARCHITECTURE.md](ARCHITECTURE.md): main flows, packages, design rules, limitations |
| Docs | [README.md](README.md), [docs/](docs/), [pyrio.readthedocs.io](https://pyrio.readthedocs.io/en/latest) |
| Examples | [examples/](examples/): LeetCode solutions written with streams |

Pyrio is a functional-style streams library. A `Stream` wraps an iterable and offers chained operations on it. A `FileStream` does the same for the content of a file and can save the result.

## Core API

```python
from pyrio import DictItem, Optional, Stream
from pyrio.fs import FileStream  # needs the fs extra
```

| Goal | Methods |
|------|---------|
| Create | `Stream(iterable)`, `Stream.of`, `of_nullable`, `empty`, `iterate`, `generate`, `constant`, `from_range` |
| Transform | `map`, `filter`, `filter_map`, `flat_map`, `flatten`, `peek`, `enumerate` |
| Combine | `concat`, `prepend` |
| Select | `skip`, `limit` / `head`, `tail`, `take_while`, `drop_while`, `distinct`, `view` |
| Order | `sort`, `reverse` (sorts in descending order) |
| Collect | `to_list`, `to_tuple`, `to_set`, `to_dict`, `to_string`, `collect`, `grouped_by` |
| Reduce | `reduce`, `sum`, `average`, `min`, `max`, `len`, `quantify` |
| Find and check | `find_first`, `take_first`, `take_last`, `take_nth`, `any_match`, `all_match`, `none_match`, `all_equal`, `compare_with` |
| Side effects | `for_each`, `on_close`, `close` |
| Itertools | every `itertools` function, with keyword arguments: `.batched(n=2)` |
| Recipes | `sliding_window`, `grouper`, `partition`, `round_robin`, `unique`, `subslices`, `find_indices`, … |
| Files | `FileStream.process(path, **options)` (preferred), `FileStream(path)`, `save(path, ...)` |

`view`, `take_nth`, `all_equal`, the itertools functions and the recipes exist only on `Stream`, not on `FileStream`.

```python
Stream([1, 2, 3, 4]).filter(lambda x: x % 2 == 0).map(lambda x: x * 10).to_list()
# [20, 40]

Stream({"a": 1, "b": 2}).filter(lambda i: i.value > 1).to_dict()
# {"b": 2}

Stream([3, 1, 2]).max().or_else(0)
# 3
```

## Rules for using streams

- A stream is used once. After a terminal operation, any further operation raises `IllegalStateError`.
- Intermediate operations change the stream and return the same object. They do not make a copy.
- Streams over a mapping yield `DictItem`s. Use `item.key` and `item.value`, not `item[0]`.
- `average`, `min`, `max`, `reduce`, `find_first`, `take_first`, `take_last` and `take_nth` return an `Optional`. Unwrap it with `get()` or `or_else(...)`.
- `to_dict` raises on duplicate keys, unless it gets a `merger`.
- Put `limit` or `take_while` on an infinite stream before anything that reads all of it. [Laziness](ARCHITECTURE.md#5-laziness) lists which operations do.

## Rules for using files

- Supported: json, toml, yaml, xml, ini, pickle, csv, tsv and plain text.
- Prefer `FileStream.process(path, **options)`, with options such as `f_open`, `f_read` and `format`. `FileStream(path)` is a shortcut for `process(path)`: it reads the file the same way, but takes no options.
- With both, a file with a known extension raises if it cannot be parsed. Only `process(path, default_to_plain=True)` reads it as text lines instead.
- Files with an unknown extension are tried as json, toml and xml, then read as text lines.
- `save()` without a path overwrites the source file.
- `materialize` controls what is saved. The default is a dict, so a stream of plain elements needs `materialize="list"`.
- Never load a pickle file from an untrusted source.

## Package map

| Path | Responsibility |
|------|----------------|
| `pyrio/streams` | `BaseStream` (core operations, closing) and `Stream` (factories) |
| `pyrio/iterators` | `StreamGenerator` (generators) and `ItertoolsMixin` (itertools, recipes) |
| `pyrio/decorators` | Consumed-stream guard, `@terminal`, mapping conversion |
| `pyrio/utils` | `Optional`, `DictItem` |
| `pyrio/exceptions` | Exception types |
| `pyrio/fs` | `FileStream` and the format tables |
| `pyrio/io` | INI, XML and YAML handlers |
| `tests/` | One test file per module. Input and expected files are in `tests/resources` |
| `examples/` | LeetCode solutions, tested by `tests/test_leetcode.py` and included in the docs |

## Build and verify

```shell
make sync        # uv sync --all-extras --dev
make lint        # ruff check (fixes files) + ruff format
make test        # pytest with coverage, at least 90%
make docs-build  # sphinx docs into docs/_build
make all         # sync + lint + test
```

One test file: `uv run pytest tests/test_stream.py`. Run tests from the repo root, because they use relative paths.

CI runs lint and tests on Python 3.12 to 3.15.

## Common mistakes

**Using Pyrio**

- Using a stream again after `to_list()` or another terminal operation.
- Writing `a = s.map(f)` and `b = s.map(g)` and expecting two pipelines. Both are the same stream.
- Passing positional arguments to itertools functions: `.islice(1, 3)` fails, `.islice(start=1, stop=3)` works.
- Expecting `reverse()` to flip the order of elements. It sorts them in descending order.

**Changing Pyrio**

- Adding an operation that returns a result without `@terminal`. The stream then stays open.
- Writing `yield` inside a stream method. Generators belong in `StreamGenerator` or in a private static method.
- Changing `itertools_mixin.py` without `itertools_mixin.pyi`.
- Importing a third-party package outside `pyrio/fs` and `pyrio/io`. The core has no dependencies.
- Moving lines in `examples/` without updating the line numbers in `docs/leet.md`.
- Updating `README.md` but not `docs/quickstart.md`. They share most of their text.

## Suggested agent workflow

1. Map the change to a package above.
2. Read the matching section of [ARCHITECTURE.md](ARCHITECTURE.md), and always its [Design rules](ARCHITECTURE.md#9-design-rules).
3. Check whether an existing operation, itertools function or recipe already does the job.
4. Follow the patterns of the target file, and add a test for each new behaviour or fixed bug.
5. Update `README.md` and `docs/quickstart.md` if users will notice the change.
6. Run the touched test file while working, and `make all` before handing off.

When unsure about behaviour, check the tests and [README.md](README.md) instead of guessing.
