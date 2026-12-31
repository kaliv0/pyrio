<p align="center">
  <img src="https://github.com/kaliv0/pyrio/blob/main/assets/Pyrio.jpg?raw=true" width="400" alt="Pyrio">
</p>

# PYRIO

![Python 3.X](https://img.shields.io/badge/python-^3.12-blue?style=flat-square&logo=Python&logoColor=white)
[![tests](https://img.shields.io/github/actions/workflow/status/kaliv0/pyrio/ci.yml)](https://github.com/kaliv0/pyrio/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/kaliv0/pyrio/graph/badge.svg?token=7EEG43BL33)](https://codecov.io/gh/kaliv0/pyrio)
[![docs](https://readthedocs.org/projects/pyrio/badge/?version=latest)](https://pyrio.readthedocs.io/en/latest)
[![PyPI](https://img.shields.io/pypi/v/pyrio.svg)](https://pypi.org/project/pyrio/)
[![Downloads](https://static.pepy.tech/badge/pyrio)](https://pepy.tech/projects/pyrio)

<br><b>Functional-style Streams API library</b><br>
<br>Facilitates processing of collections and iterables using fluent APIs.
<br>Gives access to files of various types (<i>json</i>, <i>toml</i>, <i>yaml</i>, <i>xml</i>, <i>ini</i>, <i>pickle</i>, <i>csv</i>, <i>tsv</i>, <i>plain text</i>) for reading and executing complex queries.
<br>Provides easy integration with <i>itertools</i>.
<br>(NB: Commonly used <i>itertools 'recipes'</i> are included as part of the main APIs.)

## How to use

### Creating streams

- stream from iterable

```python
Stream([1, 2, 3])
```

- from variadic arguments

```python
Stream.of(1, 2, 3)
```

- empty stream

```python
Stream.empty()
```

- infinite ordered stream

```python
Stream.iterate(0, lambda x: x + 1)
```

NB: in similar fashion you can create <i>finite ordered stream</i> by providing a <i>condition</i> predicate</i>

```python
Stream.iterate(10, operation=lambda x: x + 1, condition=lambda x: x < 15).to_list()
# [10, 11, 12, 13, 14]
```

- infinite unordered stream

```python
import random

Stream.generate(lambda: random.random())
```

- infinite stream with given value

```python
Stream.constant(42)
```

- stream from range
  <br>(from <i>start</i> (inclusive) to <i>stop</i> (exclusive) by an incremental <i>step</i> (defaults to 1))

```python
Stream.from_range(0, 10).to_list()
Stream.from_range(0, 10, 3).to_list()
Stream.from_range(10, -1, -2).to_list()
```

- concat
  <br>(concatenate new streams/iterables with the current one)

```python
Stream.of(1, 2, 3).concat(Stream.of(4, 5)).to_list()
Stream([1, 2, 3]).concat([5, 6]).to_list()
```

- prepend
  <br>(prepend new stream/iterable to the current one)

```python
Stream([2, 3, 4]).prepend([0, 1]).to_list()
Stream.of(3, 4, 5).prepend(Stream.of([0, 1], 2)).to_list()
```

NB: creating new stream from None raises error.
<br>In cases when the <i>iterable</i> could potentially be None use the <i>of_nullable()</i> method instead,
<br>since it returns an <i>empty stream</i> if None and a <i>regular</i> one otherwise

---

### Intermediate operations

- filter

```python
Stream([1, 2, 3]).filter(lambda x: x % 2 == 0)
```

- map

```python
Stream([1, 2, 3]).map(str).to_list()
Stream([1, 2, 3]).map(lambda x: x + 5).to_list()
```

- filter_map
  <br>(filter out all None or discard_falsy values (if discard_falsy=True) and applies mapper function to the elements of the stream)

```python
Stream.of(None, "foo", "", "bar", 0, []).filter_map(str.upper, discard_falsy=True).to_list()
# ["FOO", "BAR"]
```

- flat_map
  <br>(map each element of the stream and yields the elements of the produced iterators)

```python
Stream([[1, 2], [3, 4], [5]]).flat_map(lambda x: Stream(x)).to_list()
# [1, 2, 3, 4, 5]
```

- flatten
  <br>(flattens all nested levels, or only the first <i>max_depth</i> ones if provided)

```python
Stream([[1, 2], [3, 4], [5]]).flatten().to_list()
# [1, 2, 3, 4, 5]
```

```python
Stream([1, [2, [3, [4]]]]).flatten(max_depth=1).to_list()
# [1, 2, [3, [4]]]
```

- reduce
  <br>(returns Optional)

```python
Stream([1, 2, 3]).reduce(lambda acc, val: acc + val, identity=3).get()
```

- peek
  <br>(perform the provided operation on each element of the stream without consuming it)

```python
(Stream([1, 2, 3, 4])
    .filter(lambda x: x > 2)
    .peek(lambda x: print(f"{x} ", end=""))
    .map(lambda x: x * 20)
    .to_list())
```

- enumerate
  <br>(returns each element of the Stream preceded by his corresponding index
  (by default starting from 0 if not specified otherwise))

```python
iterable = ["x", "y", "z"]
Stream(iterable).enumerate().to_list()
Stream(iterable).enumerate(start=1).to_list()
# [(0, "x"), (1, "y"), (2, "z")]
# [(1, "x"), (2, "y"), (3, "z")]
```

- view
  <br>(provides access to a selected part of the stream)

```python
Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(start=1, stop=-3, step=2).to_list()
# [2, 4, 6]
```

- distinct
  <br>(returns a stream with the distinct elements of the current one)

```python
Stream([1, 1, 2, 2, 2, 3]).distinct().to_list()
```

If a selector is passed the distinction is based on the selected item property

```python
fizz = Foo("fizz", 1)
buzz = Foo("buzz", 2)
foo = Foo("foo", 1)
bar = Foo("bar", 1)
baz = Foo("baz", 2)
qux = Foo("qux", 3)
Stream([fizz, buzz, foo, bar, baz, qux]).distinct(selector=lambda x: x.num).to_list()
# [fizz, buzz, qux]
```

- skip
  <br>(discards the first n elements of the stream and returns a new stream with the remaining ones)

```python
Stream.iterate(0, lambda x: x + 1).skip(5).limit(5).to_list()
```

- limit / head
  <br>(returns a stream with the first n elements, or fewer if the underlying iterator ends sooner)

```python
Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).limit(3).to_tuple()
Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).head(3).to_tuple()
```

- tail
  <br>(returns a stream with the last n elements, or fewer if the underlying iterator ends sooner)

```python
Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).tail(3).to_tuple()
```

- take_while
  <br>(returns a stream that yields elements based on a predicate)

```python
Stream.of(1, 2, 3, 4, 5, 6, 7, 2, 3).take_while(lambda x: x < 5).to_list()
# [1, 2, 3, 4]
```

- drop_while
  <br>(returns a stream that skips elements based on a predicate and yields the remaining ones)

```python
Stream.of(1, 2, 3, 5, 6, 7, 2).drop_while(lambda x: x < 5).to_list()
# [5, 6, 7, 2]
```

- sort
  <br>(sorts the elements of the current stream according to natural order or based on the given comparator,
  <br>and if 'reverse' flag is True, the elements are sorted in descending order)

```python
(Stream.of((3, 30), (2, 30), (2, 20), (1, 20), (1, 10))
    .sort(lambda x: (x[0], x[1]), reverse=True)
    .to_list())
# [(3, 30), (2, 30), (2, 20), (1, 20), (1, 10)]
```

- reverse
  <br>(sorts the elements of the current stream in reverse order,
  <br>alias for <i>'sort(comparator, reverse=True)'</i>)

```python
(Stream.of((3, 30), (2, 30), (2, 20), (1, 20), (1, 10))
    .reverse(lambda x: (x[0], x[1]))
    .to_list())
# [(3, 30), (2, 30), (2, 20), (1, 20), (1, 10)]
```

<br>NB: when the stream source is a mapping, each entry is a <i>DictItem</i>
<br>with <i>.key</i> / <i>.value</i> (nested mappings are exposed as tuples of DictItems via <i>.value</i>).
<br>DictItem supports unpacking (<i>key, value = item</i>), <i>with_key</i>/<i>with_value</i>,
<br><i>entries()</i> for nested mappings, <i>key_of</i>/<i>value_of</i> for sort/map (convenient alias for <i>lambda x: x.value</i>), and <i>replace_null</i>.

```python
first_dict = {"a": 1, "b": 2}
second_dict = {"x": 3, "y": 4}
(Stream(first_dict).concat(second_dict)
    .filter(lambda x: x.value % 2 == 0)
    .map(DictItem.key_of)
    .to_list())
```

- on_close
  <br>(returns an equivalent Stream with an additional <i>close handler</i> to be invoked automatically by the <i>terminal operation</i>)

```python
(Stream([1, 2, 3, 4])
    .on_close(lambda: print("Sorry Montessori"))
    .peek(lambda x: print(f"{'$' * x} ", end=""))
    .map(lambda x: x * 2)
    .to_list())
# "$ $$ $$$ $$$$ Sorry Montessori"
# [2, 4, 6, 8]
```

---

### Terminal operations

#### Collectors

- collecting result into list, tuple, set

```python
Stream([1, 2, 3]).to_list()
Stream([1, 2, 3]).to_tuple()
Stream([1, 2, 3]).to_set()
```

- into dict

```python
class Foo:
    def __init__(self, name, num):
        self.name = name
        self.num = num

Stream([Foo("fizz", 1), Foo("buzz", 2)]).to_dict(lambda x: (x.name, x.num))
# {"fizz": 1, "buzz": 2}
```

In the case of a collision (duplicate keys) the 'merger' functions indicates which entry should be kept

```python
collection = [Foo("fizz", 1), Foo("fizz", 2), Foo("buzz", 2)]
Stream(collection).to_dict(collector=lambda x: (x.name, x.num), merger=lambda old, new: old)
# {"fizz": 1, "buzz": 2}
```

<i>to_dict</i> method also supports creating dictionaries from dict DictItem objects

```python
first_dict = {"x": 1, "y": 2}
second_dict = {"p": 33, "q": 44, "r": None}
Stream(first_dict).concat(Stream(second_dict)).to_dict(DictItem.replace_null(0))
# {"x": 1, "y": 2, "p": 33, "q": 44, "r": 0}
```

e.g. you could combine streams of dicts by writing:

```python
Stream(first_dict).concat(Stream(second_dict)).to_dict()
```

(simplified from <i>'.to_dict(lambda x: x)'</i>)

- into string

```python
Stream({"a": 1, "b": [2, 3]}).to_string()
# "DictItem(key='a', value=1), DictItem(key='b', value=[2, 3])"
```

```python
Stream({"a": 1, "b": [2, 3]}).map(lambda x: {x.key: x.value}).to_string(delimiter=" | ")
# "{'a': 1} | {'b': [2, 3]}"
```

- alternative for working with collectors is using the <i>collect</i> method

```python
Stream([1, 2, 3]).collect(tuple)
Stream.of(1, 2, 3).collect(list)
Stream.of(1, 1, 2, 2, 2, 3).collect(set)
Stream.of(1, 2, 3, 4).collect(dict, lambda x: (str(x), x * 10))
Stream.of("x", "y", "z").collect(str, str_delimiter="->")
```

- grouping

```python
Stream("AAAABBBCCD").grouped_by(collector=lambda key, grouper: (key, len(grouper)))
# {"A": 4, "B": 3, "C": 2, "D": 1}
```

```python
coll = [Foo("fizz", 1), Foo("fizz", 2), Foo("fizz", 3), Foo("buzz", 2), Foo("buzz", 3), Foo("buzz", 4), Foo("buzz", 5)]
Stream(coll).grouped_by(
    classifier=lambda obj: obj.name,
    collector=lambda key, grouper: (key, [(obj.name, obj.num) for obj in list(grouper)]))
# {"fizz": [("fizz", 1), ("fizz", 2), ("fizz", 3)],
#  "buzz": [("buzz", 2), ("buzz", 3), ("buzz", 4), ("buzz", 5)]}
```

#### Other terminal operations

- for_each

```python
Stream([1, 2, 3, 4]).for_each(lambda x: print(f"{'#' * x} ", end=""))
```

- len
  <br>(returns the count of elements in the stream)

```python
Stream([1, 2, 3, 4]).filter(lambda x: x % 2 == 0).len()
```

- sum

```python
Stream.of(1, 2, 3, 4).sum()
```

- min
  <br>(returns Optional with the minimum element of the stream)

```python
Stream.of(2, 1, 3, 4).min().get()
```

- max
  <br>(returns Optional with the maximum element of the stream)

```python
Stream.of(2, 1, 3, 4).max().get()
```

- average
  <br>(returns Optional with the average value of elements in the stream)

```python
Stream.of(1, 2, 3, 4, 5).average().get()
```

- find_first
  <br>(search for an element of the stream that satisfies a predicate,
  returns an Optional with the first found value, if any, or None)

```python
Stream.of(1, 2, 3, 4).filter(lambda x: x % 2 == 0).find_first().get()
```

- any_match
  <br>(returns whether any elements of the stream match the given predicate)

```python
Stream.of(1, 2, 3, 4).any_match(lambda x: x > 2)
```

- all_match
  <br>(returns whether all elements of the stream match the given predicate)

```python
Stream.of(1, 2, 3, 4).all_match(lambda x: x > 2)
```

- none_match
  <br>(returns whether no elements of the stream match the given predicate)

```python
Stream.of(1, 2, 3, 4).none_match(lambda x: x < 0)
```

- take_first
  <br>(returns Optional with the first element of the stream or a default value)

```python
Stream({"a": 1, "b": 2}).take_first().get()
Stream([]).take_first(default=33).get()
# DictItem(key="a", value=1)
# 33
```

- take_last
  <br>(returns Optional with the last element of the stream or a default value)

```python
Stream({"a": 1, "b": 2}).take_last().get()
Stream([]).take_last(default=33).get()
```

- compare_with
  <br>(compares linearly the contents of two streams based on a given comparator)

```python
fizz = Foo("fizz", 1)
buzz = Foo("buzz", 2)
Stream([buzz, fizz]).compare_with(Stream([fizz, buzz]), lambda x, y: x.num == y.num)
```

- quantify
  <br>(count how many of the elements are Truthy or evaluate to True based on a given predicate)

```python
Stream([2, 3, 4, 5, 6]).quantify(predicate=lambda x: x % 2 == 0)
```

NB: although the Stream is closed automatically by the <i>terminal operation</i>
<br> you can still close it by hand (if needed) invoking the <i>close()</i> method.
<br> In turn that will trigger the <i>close_handler</i> (if such was provided)

---

### Itertools integration

Invoke selected <i>itertools</i> function directly as native Stream method and pass its arguments as **kwargs

```python
import operator

Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).islice(start=3, stop=8).to_list()
Stream.of(1, 2, 3, 4, 5).accumulate(func=operator.mul).to_list()
Stream(range(3)).permutations(r=3).to_list()

```

#### Itertools 'recipes'

Invoke the 'recipes' described [here](https://docs.python.org/3/library/itertools.html#itertools-recipes) as stream methods and pass required key-word arguments

```python
Stream([1, 2, 3]).ncycles(count=2).to_list()
Stream.of(2, 3, 4).take_nth(10, default=66).get()
Stream(["ABC", "D", "EF"]).round_robin().to_list()
```

---

### FileStreams

<i>NB: use <b>'pip install pyrio[fs]'</b> to install necessary extra dependencies</i>

#### Querying files

NB: <i>FileStream(path)</i> is a shortcut for <i>FileStream.process(path)</i>.
<br>Use <i>process</i> to pass reading options, e.g. <i>format="json"</i>.

- working with <i>json</i>, <i>toml</i>, <i>yaml</i>/<i>yml</i>, <i>xml</i>, <i>ini</i>/<i>cfg</i>, <i>pickle</i>/<i>pkl</i> files
  <br>NB: a <b>mapping root</b> (JSON/YAML object, etc.) is a stream of <i>DictItem</i> entries,
  <br>and a <b>sequence root</b> (JSON/YAML array) is a stream of plain elements (often dict records).
  <br><i>json</i>/<i>yaml</i>/<i>pickle</i> scalar roots are wrapped as a one-element stream

```python
from pyrio.fs import FileStream

FileStream("path/to/file").map(lambda x: f"{x.key}=>{x.value}").to_tuple()
# ("abc=>xyz", "qwerty=>42")
```

```python
(FileStream("path/to/file")
 .filter(lambda x: "a" in x.key)
 .map(lambda x: x.with_value(sum(x.value) * 10))
 .sort(DictItem.value_of, reverse=True)
 .map(lambda x: f"{str(x.value)}::{x.key}")
 .to_list())
# ["230::xza", "110::abba", "30::a"]
```

- querying <i>csv</i> and <i>tsv</i> files
  <br>(each row is read as a dict with keys taken from the header)

```python
FileStream("path/to/file").map(lambda x: f"fizz: {x['fizz']}, buzz: {x['buzz']}").to_tuple()
# ("fizz: 42, buzz: 45", "fizz: aaa, buzz: bbb")
```

```python
from operator import itemgetter

FileStream("path/to/file").map(itemgetter('fizz')).to_list()
# ['42', 'aaa']
```

You could query nested mappings via <i>entries()</i> (or <i>Stream(x.value)</i>)

```python
# file.json → {"user": {"Name": "Ada", "id": 1}, "admin": {"Name": "Grace", "id": 2}}

(FileStream("path/to/file.json")
    .filter(lambda x: x.key == "user")
    .flat_map(lambda x: x.entries())  # stream of nested DictItems
    .map(lambda y: f"{y.key}={y.value}")
    .to_list())
# ["Name=Ada", "id=1"]
```

- reading <i>plain text</i>
  <br>(known plain suffixes like <i>.txt</i>/<i>.log</i>/<i>.md</i>, or files with unknown extension that are not <i>json</i>/<i>toml</i>/<i>xml</i>)

```python
(FileStream("path/to/lorem/ipsum")
    .map(lambda x: x.strip())
    .enumerate()
    .filter(lambda line: "id" in line[1])
    .to_dict()
)

# {1: "sed do eiusmod tempor incididunt ut labore et dolore magna aliqua.",
#  6: "Excepteur sint occaecat cupidatat non proident, sunt in culpa",
#  7: "qui officia deserunt mollit anim id est laborum."}
```

NB: FileStream raises an error (e.g. <i>JSONDecodeError</i>) if a file with a known extension cannot be parsed.
<br>If the extension is unknown, FileStream sniffs <i>json</i>/<i>toml</i>/<i>xml</i>, then falls back to plain text.
<br>Pass <i>default_to_plain=True</i> to skip sniffing and to read broken files as plain text.

```python
# JSON content with unknown extension → sniffed as JSON
FileStream("path/to/data.foo").map(lambda x: x.key).to_list()
# ["abc", "qwerty"]

# same file, skip sniff → plain lines
FileStream.process("path/to/data.foo", default_to_plain=True).to_list()
# ['{\n', '  "abc": "xyz",\n', ...]
```

- reading a file with <i>process()</i> method
  - use extra <i>f_open</i> options (for the underlying <i>open file</i> function)
  - <i>f_read</i> (options for the format loader - usually forwarded to the underlying library, e.g. tomllib/json - some formats also accept pyrio-specific options, see XML / INI below)
  - <i>format</i> forces a file reader (bare or dotted, e.g. <i>'yaml'</i> / <i>'.yaml'</i>) regardless of path suffix (e.g. for JSON content saved as <i>.toml</i>) - on failure raises unless <i>default_to_plain=True</i>

```python
from decimal import Decimal

(FileStream.process(
    file_path="path/to/file.json",
    f_open={"encoding": "utf-8"},
    f_read={"parse_float": Decimal})
 .map(lambda x:x.value).to_list())
# ['foo', True, Decimal('1.22'), Decimal('5.456367654')]
```

```python
# YAML content under a non-YAML name
FileStream.process("/etc/myapp/app.env", format="yaml").map(
    lambda x: f"{x.key}=>{x.value}"
).to_tuple()
# ("abc=>xyz", "qwerty=>42")
```

To include the <i>root</i> tag when loading an <i>.xml</i> file pass <i>'include_root=True'</i>

```python
FileStream.process("path/to/custom_root.xml", include_root=True).map(
    lambda x: f"root={x.key}: inner_records={str(x.value)}"
).to_list()
# ["root=custom-root: inner_records={'abc': 'xyz', 'qwerty': '42'}"]
```

INI defaults to a flat ConfigParser shape (section names as keys, string values, DEFAULT keys merged into sections).
<br>Opt into pyrio sugar via <i>f_read</i> or as keyword args to <i>process()</i>:
  - <i>merge_defaults</i> (default <i>True</i>) - <i>False</i> keeps section-only keys and adds a <i>"DEFAULT"</i> entry when present
  - <i>nest_sections</i> (default <i>False</i>) - dotted <i>[a.b]</i> sections become nested dicts
  - <i>split_lists</i> (default <i>False</i>) - comma-separated values become lists
  - <i>unwrap_root</i> (default <i>False</i>) - if the only top-level key is <i>"root"</i>, unwrap it

```python
FileStream.process(
    "path/to/nested.ini",
    f_read={"nest_sections": True, "split_lists": True},
).to_dict()
# {"first": {"second": ["x", "y", "z"], "still-second": {"third": "42"}}}

FileStream.process("path/to/foo.ini", unwrap_root=True).to_dict()
# {"abc": "xyz", "qwerty": "42"}
```

---

#### Saving to a file

- write the contents of a FileStream by passing a <i>file_path</i> to the <i>save()</i> method

```python
in_memory_dict = Stream(json_dict).filter(lambda x: len(x.key) < 6).to_tuple()
FileStream("path/to/file.json").prepend(in_memory_dict).save("./tests/resources/updated.json")
```

If no path is given, the source file for the FileStream will be <i>updated</i>

```python
FileStream("path/to/file.json").concat(in_memory_dict).save()
```

NB: if while updating the file something goes wrong, the original content will be restored/preserved
<br>File permissions are kept, symlinks are followed and saving to a read-only file raises <i>PermissionError</i>

- handle null values
  <br>(pass <i>null_handler</i> function to replace null values)

```python
FileStream("path/to/file.json").save(
    "path/to/test.toml",
    null_handler=DictItem.replace_null("Unknown", recursive=True),
)
```

NB: useful for writing <i>.toml</i> files which don't allow None values
<br>(toml save() replaces all None values with <i>"N/A"</i> when no <i>null_handler</i> is passed)
<br><i>replace_null</i> replaces None elements and None values in DictItems and <i>(key, value)</i> pairs,
<br>pass <i>recursive=True</i> to replace nested ones too, e.g. in rows of <i>.csv</i> files

NB: <i>.yaml</i> files keep the order of the stream (pass <i>f_write={"sort_keys": True}</i> to sort by key),
<br>and saving types unknown to <i>safe YAML</i> (e.g. <i>Decimal</i> or custom classes) raises an error

- passing advanced <i>file open</i> and <i>write</i> options
  <br>similarly to the <i>process</i> method you could provide
  - <i>f_open</i> (for the underlying <i>open</i> function)
  - <i>f_write</i> (options for the format dumper - usually forwarded to the underlying library, e.g. tomli-w/pyyaml - some formats also accept pyrio-specific options, see XML / INI / plain text below)

```python
FileStream("path/to/file.json").concat(in_memory_dict).save(
    file_path="merged.xml",
    f_open={"encoding": "utf-8"},
    f_write={"indent": 4},
)
```

E.g. to <i>append</i> to existing file pass <i>f_open={"mode": "a"}</i> to the <i>save()</i> method.
<br>Only <i>"w"</i> and <i>"a"</i> modes are supported (also <i>"wb"</i>, <i>"a+"</i> etc.), and <i>.json</i>, <i>.xml</i> and <i>.pickle</i> files cannot be appended to.
<br>Appending to <i>.csv</i>/<i>.tsv</i> doesn't repeat the header, so the columns must be in the same order as in the file.
<br>NB: By default saving <i>plain text</i> uses <i>"\n"</i> as <i>delimiter</i> between items (unless they already end with one),
<br>you can pass <i>custom delimiter</i> using <i>f_write</i>

```python
(FileStream("path/to/lorem/ipsum")
    .map(lambda line: line.strip())
    .enumerate()
    .filter(lambda line: "ad" in line[1])
    .map(lambda line: f"line:{line[0]}, text='{line[1]}'")
    .save(f_open={"mode": "a"}, f_write={"delimiter": " || "})
)

# Lorem ipsum...
# ...
# line:0, text='Lorem ipsum dolor sit amet, consectetur adipisicing elit,' || line:2, text='Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris'
```

When working with <i>plain text</i> you can pass <i>'header'</i> and <i>'footer'</i> as <i>f_write</i> options
<br>to be prepended or appended to the FileStream output

```python
(FileStream("path/to/lorem/ipsum")
  .map(lambda line: line.strip())
  .enumerate()
  .filter(lambda line: line[0] == 3)
  .map(lambda line: f"{line[0]}: {line[1]}")
  .save(f_open={"mode": "a"}, f_write={"header": "\nHeader\n", "footer": "\nFooter\n"})
 )

# Lorem ipsum...
# ...
# qui officia deserunt mollit anim id est laborum.
#
# Header
# 3: nisi ut aliquip ex ea commodo consequat.
# Footer
#
```

To add <i>custom root</i> tag when saving an <i>.xml</i> file pass <i>'xml_root="my-custom-root"'</i>

```python
FileStream("path/to/file.json").concat(in_memory_dict).save(
    file_path="path/to/custom.xml",
    f_open={"encoding": "utf-8"},
    f_write={"indent": 4},
    xml_root="my-custom-root",
)
```

When saving <i>.ini</i>/<i>.cfg</i>, pass sugar via <i>f_write</i> or as keyword args to <i>save()</i>:
  - <i>nest_sections</i> (default <i>False</i>) - nested dicts become dotted sections
  - <i>join_lists</i> (default <i>True</i>) - lists become <i>"a, b"</i> strings
  - <i>wrap_root</i> (default <i>False</i>) - wrap the payload under a <i>[root]</i> section (useful for top-level scalars)

```python
FileStream("path/to/nested.json").save(
    "path/to/out.ini",
    nest_sections=True,
)

FileStream("path/to/flat.json").save("path/to/out.ini", wrap_root=True)
```

- control how the stream is turned into the object passed to mapping dumpers with <i>materialize</i>
  <br>one of: <i>'dict'</i> (default), <i>'list'</i>, <i>'tuple'</i>, <i>'raw'</i> (exactly one element), or a callable
  <br>NB: the target format must accept that shape - <i>json</i>/<i>yaml</i>/<i>pickle</i> allow lists
  <br><i>toml</i>/<i>xml</i>/<i>ini</i> expect a dict

```python
FileStream("path/to/file.json").map(lambda x: x.key).save(
    "path/to/keys.json",
    materialize="list",
)
# ["abc", "qwerty"]

FileStream("path/to/file.json").map(lambda x: x.key).save(
    "path/to/keys.pickle",
    materialize="list",
)
```

```python
# toml / xml / ini need a mapping root
FileStream("path/to/file.json").save("path/to/out.toml")
# same as materialize="dict"
```

---

### How far can we actually push it?

```python
(
    FileStream("path/to/file.csv")
    .concat(
        FileStream("path/to/other/file.json")
        .filter(
            lambda x: (
                Stream(x.value)
                .find_first(lambda y: y.key == "name" and y.value != "Snake")
                .or_else_get(lambda: None)
            )
            is not None
        )
        .map(lambda x: x.value)
    )
    .map(lambda x: (Stream(x).to_dict(DictItem.replace_null("N/A"))))
    .save("path/to/third/file.tsv")
)
```

### Can we tackle leetcode?

<p align="center">
  <img src="https://github.com/kaliv0/pyrio/blob/main/assets/Leet.png?raw=true" width="260" alt="Leet">
</p>

Stream solutions for selected LeetCode problems live under [`examples/`](https://github.com/kaliv0/pyrio/tree/main/examples).

[70. Climbing Stairs](https://github.com/kaliv0/pyrio/tree/main/examples/leet_dp.py):

```python
def climbing_stairs(n: int) -> int:
    return (
        Stream.iterate((1, 1), lambda pair: (pair[1], pair[0] + pair[1]))
        .map(lambda pair: pair[0])
        .take_nth(n)
        .get()
    )

# climbing_stairs(10) => 89
```

[347. Top K Frequent Elements](https://github.com/kaliv0/pyrio/tree/main/examples/leet_hash.py):

```python
def top_k_frequent(nums: list[int], k: int) -> set[int]:
    counts = Stream(nums).grouped_by(collector=lambda key, group: (key, len(group)))
    return (
        Stream(counts)
        .sort(DictItem.value_of, reverse=True)
        .limit(k)
        .map(DictItem.key_of)
        .to_set()
    )

# top_k_frequent([1, 1, 1, 2, 2, 3], 2) => {1, 2}
```

[1876. Substrings of Size Three with Distinct Characters](https://github.com/kaliv0/pyrio/tree/main/examples/leet_window.py):

```python
def substrings_of_size_three_with_distinct_chars(string: str) -> int:
    return Stream(string).sliding_window(3).quantify(lambda window: len(set(window)) == 3)

# substrings_of_size_three_with_distinct_chars("aababcabc") => 4
```

More by category:
<br>[`leet_dp.py`](https://github.com/kaliv0/pyrio/tree/main/examples/leet_dp.py) · [`leet_bits.py`](https://github.com/kaliv0/pyrio/tree/main/examples/leet_bits.py) · [`leet_hash.py`](https://github.com/kaliv0/pyrio/tree/main/examples/leet_hash.py) · [`leet_window.py`](https://github.com/kaliv0/pyrio/tree/main/examples/leet_window.py) · [`leet_array.py`](https://github.com/kaliv0/pyrio/tree/main/examples/leet_array.py) · [`leet_sort.py`](https://github.com/kaliv0/pyrio/tree/main/examples/leet_sort.py) · [`leet_math.py`](https://github.com/kaliv0/pyrio/tree/main/examples/leet_math.py)

---

...in the end - how hideous can it get?

<p align="center">
  <img src="https://github.com/kaliv0/pyrio/blob/main/assets/Chubby.jpg?raw=true" width="400" alt="Chubby">
</p>
