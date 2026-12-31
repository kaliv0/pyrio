# Pyrio architecture

How Pyrio works inside: its classes, main flows, packages, and the rules that changes must respect.
For user documentation, see [README.md](README.md) and [docs/](docs/). For build steps, run `make help`.

## Contents

1. [Overview](#1-overview)
2. [Main flows](#2-main-flows)
3. [Packages](#3-packages)
4. [Stream lifecycle](#4-stream-lifecycle)
5. [Laziness](#5-laziness)
6. [Itertools integration](#6-itertools-integration)
7. [Mappings and DictItem](#7-mappings-and-dictitem)
8. [FileStream](#8-filestream)
9. [Design rules](#9-design-rules)
10. [Known limitations and caveats](#10-known-limitations-and-caveats)

## 1. Overview

A stream is a thin object around one iterable. Each operation replaces that iterable with a new one built on top of it, until a terminal operation reads the result and closes the stream.

```mermaid
classDiagram
    BaseStream <|-- Stream
    ItertoolsMixin <|-- Stream
    BaseStream <|-- FileStream
    BaseStream ..> StreamGenerator : builds iterators with
    BaseStream ..> Optional : returns
    BaseStream ..> DictItem : maps dict entries to

    class BaseStream {
        filter() map() sort() ...
        to_list() reduce() ...
        on_close() close()
    }
    class ItertoolsMixin {
        any itertools function
        recipes
    }
    class Stream {
        of() iterate() generate() ...
    }
    class FileStream {
        process()
        save()
    }
```

- **`BaseStream`** has the core operations and the lifecycle.
- **`Stream`** adds factory methods and, through `ItertoolsMixin`, everything from `itertools`.
- **`FileStream`** reads a file into a stream and can save it back. It extends `BaseStream`, not `Stream`, so it has no itertools methods and no factories.

The core has no dependencies. Only `pyrio.fs` needs third-party packages, which come with the `fs` extra.

## 2. Main flows

### Running a pipeline

```python
Stream([1, 2, 3]).filter(is_odd).map(double).to_list()
```

```mermaid
flowchart LR
    src["[1, 2, 3]"] --> f["filter generator"]
    f --> m["map generator"]
    m --> t["to_list()"]
    t --> c["close()"]
```

1. `Stream(...)` stores the iterable. Nothing is read.
2. `filter` and `map` wrap `self._iterable` in a generator and **return the same stream object**.
3. `to_list` pulls the elements through the chain, one at a time.
4. The stream closes itself, even if an operation raised. Any later operation raises `IllegalStateError`.

### Reading a file

1. `FileStream.process(path, **options)`, or `FileStream(path)` without options, checks the path, picks a reader by file extension, and parses the **whole file** into memory.
2. If parsing fails, it raises the parser's error. Files with an unknown extension are tried as other formats, then read as plain text (see [Choosing a format](#choosing-a-format)).
3. The result becomes the iterable of an ordinary stream.

### Saving a file

1. `save()` picks a writer by the extension of the target, which is the source file by default.
2. The stream is evaluated in full.
3. The output goes to a temporary file, which then replaces the target (see [Writing](#writing)).

## 3. Packages

| Package | Does | Uses from Pyrio |
|---|---|---|
| `pyrio.streams` | `BaseStream` and `Stream` | `iterators`, `decorators`, `utils`, `exceptions` |
| `pyrio.iterators` | `StreamGenerator`: generators behind the core operations. `ItertoolsMixin`: itertools and recipes | `decorators`, `utils`, `exceptions` |
| `pyrio.decorators` | Consumed-stream guard, `@terminal`, mapping conversion | `utils`, `exceptions` |
| `pyrio.utils` | `Optional` and `DictItem` | `exceptions` |
| `pyrio.exceptions` | Exception types | none |
| `pyrio.fs` | `FileStream` and the format tables | `streams`, `decorators`, `utils`, `exceptions`, `io` |
| `pyrio.io` | `load` / `dump` for INI, XML and YAML | none |

Imports go down this list of layers: `fs` → `streams` → `iterators` → `decorators` → `utils` → `exceptions`. Two places need a class from a higher layer, and import it inside the function to avoid a cycle: `DictItem.entries` and `Optional.to_stream` (both `Stream`).

`import pyrio` does not load `pyrio.fs`. Without the extra, importing `pyrio.fs` raises an error that names the missing `pyrio[fs]`.

Where new code goes:

- **A new core operation:** the method in `BaseStream`, its generator in `StreamGenerator`.
- **A new itertools recipe:** `ItertoolsMixin`, and its signature in `itertools_mixin.pyi`.
- **A new way to create a stream:** a classmethod on `Stream`.
- **A new file format:** the tables in `file_stream.py` (see [Adding a format](#adding-a-format)).

## 4. Stream lifecycle

A stream is open until it is closed, and it cannot be reopened. The state is one flag, `_is_consumed`.

### The guard

Two decorators in `decorators/handler.py` work together:

- **`@pre_call(handle_consumed)`** on a class wraps each public instance method defined in it. The wrapper raises `IllegalStateError` if the stream is closed.
- **`@terminal`** on a method marks it as terminal. For these, the wrapper also calls `close()` in a `finally` block.

`pre_call` skips names that start with `_`, classmethods, staticmethods and properties. It also skips `close`, which must be safe to call twice. `__iter__`, `__repr__` and the itertools wrapper in `__getattr__` therefore call `raise_if_consumed` themselves. `__iter__` does it when the first element is read, because the stream may be closed after `iter()` is called.

Stream methods read `self._iterable`, so each call is checked only once, by the wrapper. The source is not exposed to users, who read a stream by looping over it.

`pre_call` only sees methods defined in the class it decorates, so every class in the hierarchy that adds operations needs it.

### Closing

A stream closes when:

- a terminal operation ends, normally or with an error,
- a loop over it (`for x in stream`) ends or its iterator is closed,
- `close()` is called.

`close()` runs the `on_close` handlers, last added first. All of them run even if some fail. Then a single error is raised as it is, and several are raised as an `ExceptionGroup`.

A terminal method may call another one, as `collect` calls `to_list`. The inner call closes the stream and the second `close()` does nothing. But after the inner call, no other guarded method can be used on that stream.

## 5. Laziness

Most intermediate operations read nothing until a terminal operation starts. They differ in how much they hold in memory once it does:

| Operations | Reads the source | Holds in memory |
|---|---|---|
| `filter`, `map`, `flat_map`, `peek`, `limit`, … | one element at a time | nothing |
| `distinct`, `unique_ever_seen` | one element at a time | all distinct elements (or keys) |
| `tail` | fully, at the terminal operation | last n elements |
| `sort`, `reverse` | fully, at the terminal operation | everything |
| `unique`, `ncycles`, `repeat_func`, `round_robin`, `subslices`, `view` with negative bounds, `advance()` without n | **fully, as soon as they are called** | everything (`advance()`: nothing) |

The last row matters for infinite streams: these calls never return, even if a `limit` follows. If the source is a list or a tuple, `view`, `round_robin` and `subslices` don't need to read or copy it first. Some `itertools` functions, such as `product` and `combinations`, also read their whole input when called.

Explicit argument checks, such as `count < 0`, belong in the stream method, not in the generator. A generator body runs only when it is read, so an error raised there would appear far from the wrong call. Wrong types are not checked separately, so some of them fail only then.

## 6. Itertools integration

`ItertoolsMixin.__getattr__` is called for names that the stream does not define. It looks the name up in `itertools` and returns a wrapper that takes **keyword arguments only**. An unknown name raises `MethodNotFoundError`.

`_integrate` then decides where the stream goes in the call, because itertools functions do not agree on this:

| Functions | Called as |
|---|---|
| `islice` | `func(iterable, start, stop, step)`, by name. Other names raise `TypeError` |
| `repeat`, `tee`, `chain` | `func(iterable, *values)` |
| `dropwhile`, `filterfalse`, `starmap`, `takewhile` | `func(*values, iterable)` |
| `product`, `zip_longest` | `func(*iterable, **kwargs)` |
| everything else | by keyword, with the stream as `iterable` or `data` if the function has such a parameter |

`islice` treats missing arguments like a slice does: `islice(start=2)` means `[2:]`. In the second and third row the names of the arguments are ignored and **only their order counts**.

The recipes (`sliding_window`, `grouper`, `partition`, …) are ordinary methods of the mixin.

`itertools_mixin.pyi` lists the dynamic methods for editors and type checkers. It is written by hand, so it must be updated together with the code.

## 7. Mappings and DictItem

A stream over a mapping is a stream of `DictItem(key, value)`. The conversion happens in these places:

- `BaseStream.__init__`, for the source of the stream. Later changes to the mapping are not seen by the stream.
- `@map_dict_items` on `StreamGenerator.concat`, for mappings passed to `concat` and `prepend`. `_integrate` applies it to `chain` too.

`DictItem` keeps the original value in `_value`. The `value` property shows a nested dict as a tuple of `DictItem`s, built on first access and cached. Dicts inside lists are not converted.

`to_dict` reads `_value` directly, so nested dicts come back as plain dicts, and no time is lost on converting them. `to_dict` accepts `DictItem`s and tuples, and raises `IllegalStateError` on a duplicate key unless it gets a `merger`.

Operations that may find nothing (`find_first`, `max`, `reduce`, …) return an `Optional`. It treats `None` as empty, so a found `None` looks the same as no result.

## 8. FileStream

### Construction

There are two ways to open a file:

| Call | Options | Use |
|---|---|---|
| `FileStream.process(path, **options)` | `f_open`, `f_read`, `format`, `default_to_plain`, and format-specific ones such as `include_root` | preferred |
| `FileStream(path)` | none, passing any raises `TypeError` | shortcut for `process(path)` |

Without options both do the same. Both raise if a file with a known extension cannot be parsed. Only `process` can read it as plain text instead, with `default_to_plain=True`.

The file is loaded in `__new__`, which `process` calls directly. `__init__` is empty and only gives the constructor its simple signature.

### Format tables

| Table | Formats | Handled by |
|---|---|---|
| `DSV_CONFIG` | csv, tsv | `csv.DictReader` / `DictWriter`, a dict per row |
| `MAPPING_READ_CONFIG`, `MAPPING_WRITE_CONFIG` | json, toml, yaml, xml, ini, pickle | the module named in the table |
| `PLAIN_FORMATS` | txt, log, md, env, … | text lines |

An entry of a mapping table names the module, the function, the file mode, the parse error (read only), whether it can be appended to (write only) and the extra options it accepts. The module is imported when the format is first used. `AliasDict` maps `.yml`, `.cfg` and `.pkl` to their main names.

Options reach three places: `f_open` goes to `open()`, `f_read` / `f_write` go to the parser or dumper, and other keyword arguments go to Pyrio's own handlers if they are listed in `extra_keys`.

Unknown options usually raise `TypeError`, but Pyrio itself checks only a few of them:

- Keyword arguments of `process` and `save`: the name must be in `extra_keys` of at least one format.
- `f_write` for plain text, because no library is involved.
- `f_open`, `f_read` and `f_write` are otherwise passed on as they are, and `open()` or the underlying library (e.g. `json`) validates them, if it makes such a check.

`pyrio.io` has a handler only where the library alone does not fit: INI (nested sections, lists), XML (root element) and YAML (`parse_float`, safe output that keeps the order of keys).

### Choosing a format

```mermaid
flowchart TB
    start["Path"] --> forced{"format= given?"}
    forced -->|yes| one["Try that format"]
    forced -->|no| ext{"Known extension?"}
    ext -->|yes| one
    one -->|"fails"| dflt{"default_to_plain?"}
    dflt -->|no| err["Raise the parse error"]
    dflt -->|yes| plain["Read as plain text"]
    ext -->|no| skip{"default_to_plain?"}
    skip -->|yes| plain
    skip -->|no| sniff["Sniff: json, toml, xml"]
    sniff -->|"all fail"| plain
```

- A known extension is always trusted, so JSON inside `x.toml` raises. Use `format="json"` for such files.
- Empty files follow the rules of their format: valid for TOML, YAML, INI and CSV, an error for JSON, XML and pickle.
- Only strict formats are sniffed. YAML and CSV accept almost any text, and loading a wrong file as pickle is unsafe.
- `f_read` belongs to a specific format, so sniffed formats do not receive it.
- With `encoding`, `errors` or `newline` in `f_open`, TOML and XML are not sniffed, because they are read in binary mode.
- A `UnicodeDecodeError` is raised at once, even with `default_to_plain=True`. It means a wrong encoding or a binary file, which cannot be read as text either.

### Writing

The extension of the target picks the format. If the target is the source file and its extension is plain or unknown, `save()` uses the format the file was read with.

The stream becomes one object before it is written. For mapping formats `materialize` decides which: a dict by default, or a list, a tuple, a single raw element, or the result of a callable. TOML has no null, so every `None` becomes `"N/A"` there, nested ones too. A `null_handler` replaces this default, and any `None` it leaves raises an error.

`_atomic_write` then protects the target:

1. Create a temporary file in the same directory, so that the final step stays on one file system. It gets the permissions of the existing file, or the system defaults for a new one.
2. When appending, copy the current content into it.
3. Write the output.
4. Replace the target with `os.replace`. On any error, delete the temporary file and leave the target as it was.

Symlinks are followed, so the file they point to is updated. Read-only files and targets that are not regular files, such as `/dev/null`, are refused.

Only modes that write (`"w"`) or append (`"a"`) are accepted. JSON, XML and pickle files hold a single document, so they cannot be appended to.

Evaluating the stream closes it, so **`on_close` handlers run before the file is written**. If a handler raises, nothing is saved.

### Adding a format

1. Add it to `MAPPING_READ_CONFIG` and `MAPPING_WRITE_CONFIG`, with aliases in both. For a text format, `PLAIN_FORMATS` is enough.
2. Write a module in `pyrio/io` only if the library does not fit the `load(file, **options)` / `dump(data, file, **options)` shape.
3. Add a new library to the `fs` extra in `pyproject.toml`.
4. Add it to `SNIFF_FORMATS` only if its parser reliably rejects other formats.
5. Add tests, with files in `tests/resources`, and update `README.md` and `docs/quickstart.md`.

## 9. Design rules

Check these before changing the code they concern.

**Streams**

- An intermediate operation sets `self._iterable` and returns `self`.
- An operation that returns a result is marked `@terminal`.
- A class that adds operations is decorated with `@pre_call(handle_consumed)`.
- Never write `yield` in a stream method, because that turns the method itself into a generator. Generator functions live in `StreamGenerator` or in private static methods. Generator expressions are fine.
- Explicit argument checks belong in the stream method, not in the generator.
- Inside a guarded method use `self._iterable`. Read another stream by iterating over it, which checks that it is open and closes it at the end.
- `__repr__` never reads from an iterator, because that would consume elements, and never raises on a closed stream.

**Packages**

- The core has no third-party dependencies, and `import pyrio` does not load `pyrio.fs`.
- Imports follow the layers in [section 3](#3-packages).
- `itertools_mixin.pyi` changes together with `itertools_mixin.py`.

**Files**

- Files are written only through `_atomic_write`.
- Pickle is never sniffed.

**Docs**

- `docs/leet.md` includes code from `examples/` by line number. When lines move there, update it.

## 10. Known limitations and caveats

**Streams**

- **A stream is not copied by its operations.** `a = s.map(f)` and `s` are the same object, so one stream cannot be split into two pipelines.
- **`flatten` is recursive**, so very deep nesting can reach Python's recursion limit if `max_depth` is not specified.

**Files**

- **The whole file is loaded into memory.** There is no lazy reading.
- **Saving replaces the file with a new one.** Permissions are kept, but ACLs and hard links are not, and the owner and group become those of the user who saves.
- **Appending to TOML is safe only for new tables.** A plain key becomes part of the last table in the file, if there is one, and a table or key that already exists makes the file invalid.
- **Saving an XML file in place renames its root element to `root`**, because reading keeps only the content of the root. Pass `save(xml_root="my-root")` to keep the name.
- **A single `%` in INI values, as in `100%`, raises an error**, because `ConfigParser` uses it for interpolation. Pass `{"interpolation": None}` in `f_read` to read such files, and in `f_write` to save them.
- **Loading a pickle file can run code from it.** Open only trusted ones.
- **Some options are ignored without an error:** keyword arguments of `process` and `save` that belong to another format (`xml_root` for JSON), `f_read` for plain text, and other `f_read` options for YAML when `parse_float` is given.
