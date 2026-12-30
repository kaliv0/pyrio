import itertools as it
import operator
from collections import deque

import pytest

from pyrio import DictItem, Stream
from pyrio.exceptions import IllegalStateError, MethodNotFoundError


def test_accumulate():
    assert Stream.of(1, 2, 3, 4, 5).accumulate().to_list() == list(it.accumulate([1, 2, 3, 4, 5]))
    assert Stream.of(1, 2, 3, 4, 5).accumulate(initial=100).to_list() == list(
        it.accumulate([1, 2, 3, 4, 5], initial=100)
    )

    # NB -> 'func' although it's 'function' in the docs (!)
    assert Stream.of(1, 2, 3, 4, 5).accumulate(func=operator.mul).to_list() == list(
        it.accumulate([1, 2, 3, 4, 5], operator.mul)
    )


def test_batched():
    flattened_data = ["roses", "red", "violets", "blue", "sugar", "sweet"]
    assert Stream(flattened_data).batched(n=2).to_list() == list(it.batched(flattened_data, 2))


def test_chain():
    assert Stream("ABC").chain(iterable="DEF").to_list() == list(it.chain("ABC", "DEF"))


def test_itertools_chain_mapping():
    assert (
        Stream({"a": 1}).chain(iterable={"b": 2}).to_list()
        == Stream({"a": 1}).concat({"b": 2}).to_list()
        == [DictItem(key="a", value=1), DictItem(key="b", value=2)]
    )


def test_combinations():
    assert Stream.of(1, 2, 3, 4).combinations(r=3).to_list() == list(it.combinations([1, 2, 3, 4], r=3))


def test_combinations_with_replacement():
    assert Stream("ABC").combinations_with_replacement(r=2).to_list() == list(
        it.combinations_with_replacement("ABC", r=2)
    )


def test_compress():
    data = "ABCDEF"
    selectors = [1, 0, 1, 0, 1, 1]
    assert Stream(data).compress(selectors=selectors).to_list() == list(it.compress(data, selectors))


def test_count():
    assert Stream.empty().count(start=10).limit(5).to_list() == [10, 11, 12, 13, 14]
    assert Stream.empty().count(start=10, step=2).limit(5).to_list() == [10, 12, 14, 16, 18]


def test_cycle():
    assert Stream("ABCD").cycle().limit(12).to_list() == [
        "A",
        "B",
        "C",
        "D",
        "A",
        "B",
        "C",
        "D",
        "A",
        "B",
        "C",
        "D",
    ]


def test_cycle_unexpected_argument():
    with pytest.raises(TypeError):
        Stream([1, 2]).cycle(times=2)


def test_itertools_dropwhile():
    coll = [1, 4, 6, 3, 8]
    predicate = lambda x: x < 5  # noqa
    assert Stream(coll).dropwhile(predicate=predicate).to_list() == list(it.dropwhile(predicate, coll))


def test_itertools_filterfalse():
    coll = [1, 4, 6, 3, 8]
    predicate = lambda x: x < 5  # noqa
    assert Stream(coll).filterfalse(predicate=predicate).to_list() == list(it.filterfalse(predicate, coll))


def test_itertools_groupby():
    assert Stream("AAAABBBCCD").groupby().to_dict(lambda x: (x[0], list(x[1]))) == {
        "A": ["A", "A", "A", "A"],
        "B": ["B", "B", "B"],
        "C": ["C", "C"],
        "D": ["D"],
    }


def test_itertools_islice():
    letters = "ABCDEFG"
    assert Stream(letters).islice(stop=2).to_list() == list(it.islice(letters, 2))
    assert Stream(letters).islice(start=2, stop=None).to_list() == list(it.islice(letters, 2, None))
    assert Stream(letters).islice(start=0, stop=None, step=2).to_list() == list(
        it.islice(letters, 0, None, 2)
    )


def test_itertools_islice_by_name():
    assert Stream("ABCD").islice(stop=3, start=1).to_list() == ["B", "C"]
    assert Stream("ABCD").islice(start=2).to_list() == ["C", "D"]


def test_itertools_islice_unexpected_argument():
    with pytest.raises(TypeError):
        Stream("ABCD").islice(a=1, b=3)


def test_itertools_pairwise():
    letters = "ABCDEFG"
    assert Stream(letters).pairwise().to_list() == list(it.pairwise(letters))


def test_permutations():
    assert Stream(range(3)).permutations(r=3).to_list() == list(it.permutations(range(3), r=3))


def test_product():
    assert Stream.of("ABCD", "xy").product().to_list() == list(it.product("ABCD", "xy"))
    assert Stream.of([1, 2, 3, 4], [5, 6]).product().to_list() == list(it.product([1, 2, 3, 4], [5, 6]))
    assert Stream.of(range(3)).product(repeat=2).to_list() == list(it.product(range(3), repeat=2))

    assert Stream.of(range(3)).concat(Stream.of([100, 200, 300])).product(repeat=2).to_list() == list(
        it.product(range(3), [100, 200, 300], repeat=2)
    )

    assert Stream.of([1, 2, 3]).concat(Stream.of(range(100, 400, 100))).product(repeat=2).to_list() == list(
        it.product([1, 2, 3], range(100, 400, 100), repeat=2)
    )


def test_repeat():
    assert Stream(10).repeat().limit(3).to_list() == [10, 10, 10]
    assert Stream(10).repeat(times=3).to_list() == list(it.repeat(10, times=3))


def test_starmap():
    assert Stream([(2, 5), (3, 2), (10, 3)]).starmap(function=pow).to_list() == list(
        it.starmap(pow, [(2, 5), (3, 2), (10, 3)])
    )


def test_itertools_takewhile():
    coll = [1, 4, 6, 3, 8]
    predicate = lambda x: x < 5  # noqa
    assert Stream(coll).takewhile(predicate=predicate).to_list() == list(it.takewhile(predicate, coll))


def test_tee():
    coll = [1, 2, 3, 4, 5, 6]
    assert Stream(coll).tee(n=2).map(tuple).to_list() == [tuple(s) for s in it.tee(coll, 2)]


def test_zip_longest():
    assert Stream.of("ABCD", "xy").zip_longest(fillvalue="-").to_list() == list(
        it.zip_longest("ABCD", "xy", fillvalue="-")
    )
    assert Stream.of(range(3), range(2)).zip_longest().to_list() == list(it.zip_longest(range(3), range(2)))

    assert Stream.of([1, 2, 3, 4]).concat(Stream.of([5, 6, 7])).zip_longest().to_list() == list(
        it.zip_longest([1, 2, 3, 4], [5, 6, 7])
    )
    assert Stream.of(range(1, 7, 2)).concat(Stream.of([50, 60, 70])).zip_longest().to_list() == list(
        it.zip_longest(range(1, 7, 2), [50, 60, 70])
    )


def test_itertools_called_after_stream_is_consumed():
    stream = Stream([1, 2, 3])
    batched = stream.batched
    stream.to_list()

    with pytest.raises(IllegalStateError) as e:
        batched(n=2)
    assert str(e.value) == "Stream object already consumed"


def test_non_existing_function_called():
    with pytest.raises(MethodNotFoundError) as e:
        Stream.of(1, 2, 3).foo().to_list()
    assert str(e.value) == "'foo' not found"


# ### itertools  'recipes' ###
def test_tabulate():
    assert Stream.empty().tabulate(lambda x: x**2).limit(3).to_list() == [0, 1, 4]
    assert Stream.empty().tabulate(lambda x: x**2, start=3).limit(3).to_list() == [9, 16, 25]


def test_repeat_func():
    operation = lambda x, y: x * y  # noqa
    args = [2, 3]
    times = 4
    assert Stream(args).repeat_func(operation=operation, times=times).to_list() == [6, 6, 6, 6]


def test_repeat_func_without_end():
    assert Stream([2, 3]).repeat_func(operator.mul).limit(3).to_list() == [6, 6, 6]


def test_repeat_func_generator_source():
    assert Stream(i for i in [2, 3]).repeat_func(operator.mul, times=2).to_list() == [6, 6]


def test_ncycles():
    coll = {1, 2, 3}
    count = 2
    assert Stream(coll).ncycles(count).to_list() == [1, 2, 3, 1, 2, 3]


def test_ncycles_zero_times():
    assert Stream({1, 2, 3}).ncycles(count=0).to_list() == []


def test_ncycles_negative_times():
    assert Stream({1, 2, 3}).ncycles(count=-2).to_list() == []


def test_advance():
    assert Stream.of(2, 3, 4, 5).advance(n=2).to_list() == [4, 5]


def test_advance_default_start():
    assert Stream.of(2, 3, 4, 5).advance().to_list() == []


def test_advance_negative_start():
    with pytest.raises(ValueError) as e:
        Stream.of(2, 3, 4, 5).advance(n=-2).to_list()
    assert str(e.value) == "Advance boundary cannot be negative"


def test_advance_after_intermediate_ops():
    assert Stream([1, 2, 3, 4]).map(lambda x: x).advance(2).to_list() == [3, 4]
    assert Stream([5, 1, 4, 2, 3]).sort().advance(2).to_list() == [3, 4, 5]


def test_advance_infinite_stream():
    assert Stream.iterate(0, lambda x: x + 1).advance(3).limit(2).to_list() == [3, 4]


def test_take_nth():
    stream = Stream.of(2, 3, 4)
    assert stream.take_nth(1).get() == 3
    assert stream._is_consumed


def test_take_nth_default_value():
    assert Stream.of(2, 3, 4).take_nth(10, default=66).get() == 66


def test_take_nth_negative_index():
    assert Stream.of(2, 3, 4).take_nth(-1).get() == 4


def test_take_nth_not_found():
    assert Stream.empty().take_nth(2).is_empty()


def test_take_nth_negative_after_intermediate_ops():
    assert Stream([1, 2, 3]).map(lambda x: x).take_nth(-1).get() == 3
    assert Stream([5, 1, 4, 2, 3]).sort().take_nth(-1).get() == 5


def test_take_nth_negative_from_range():
    assert Stream.from_range(0, 5).take_nth(-2).get() == 3


def test_take_nth_negative_index_beyond_start():
    assert Stream([1, 2]).take_nth(-3, default=0).get() == 0
    assert Stream([1, 2]).take_nth(-3).is_empty()


def test_all_equal():
    stream = Stream([2, 2, 2])
    assert stream.all_equal(key=int)
    assert stream._is_consumed


def test_itertools_ops_blocked_when_consumed():
    stream = Stream.of(1, 2, 3)
    stream.to_list()

    with pytest.raises(IllegalStateError):
        stream.filterfalse(predicate=lambda x: False)

    with pytest.raises(IllegalStateError):
        stream.unique()

    with pytest.raises(IllegalStateError):
        stream.view(0, 1)

    with pytest.raises(IllegalStateError):
        stream.take_nth(0)


def test_all_equal_false():
    assert Stream([2, 5, 3]).all_equal() is False


def test_all_equal_custom_key(Foo):
    fizz = Foo("fizz", 42)
    buzz = Foo("buzz", 42)
    coll = [fizz, buzz]
    assert Stream(coll).all_equal(key=lambda x: x.num)
    assert Stream(coll).all_equal(key=lambda x: x.name) is False


# ### view ###
def test_view():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(2, 6).to_list() == [3, 4, 5, 6]


def test_view_default_stop():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(4).to_list() == [5, 6, 7, 8, 9]


def test_view_default_boundaries():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view().to_list() == [1, 2, 3, 4, 5, 6, 7, 8, 9]


def test_view_custom_step():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(step=2).to_list() == [1, 3, 5, 7, 9]


def test_view_custom_stop():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(stop=-3).to_list() == [1, 2, 3, 4, 5, 6]


def test_view_negative_start():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(-3).to_list() == [7, 8, 9]


def test_view_negative_stop():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(stop=-4).to_list() == [1, 2, 3, 4, 5]


def test_view_custom_boundaries():
    coll = [1, 2, 3, 4, 5, 6, 7, 8, 9]
    assert Stream(coll).view(2, -3).to_list() == [3, 4, 5, 6]
    assert Stream(coll).view(-5, -2).to_list() == [5, 6, 7]


def test_view_negative_step():
    with pytest.raises(ValueError) as e:
        Stream([1, 2, 3, 4, 5, 6, 7, 8, 9]).view(step=-1).to_list()
    assert str(e.value) == "Step must be a positive integer or None"


def test_view_stop_zero():
    assert Stream([1, 2, 3, 4, 5]).view(stop=0).to_list() == []


def test_view_negative_after_intermediate_ops():
    assert Stream([5, 1, 4, 2, 3]).sort().view(1, 3).to_list() == [2, 3]
    assert Stream([5, 1, 4, 2, 3]).sort().view(stop=-1).to_list() == [1, 2, 3, 4]

    assert Stream([1, 2, 3, 4, 5]).map(lambda x: x).view(-2).to_list() == [4, 5]
    assert Stream([1, 2, 3, 4, 5]).map(lambda x: x).view(1, -1).to_list() == [2, 3, 4]


def test_view_negative_from_range():
    assert Stream.from_range(0, 5).view(-1).to_list() == [4]
    assert Stream.from_range(0, 5).view(stop=-2).to_list() == [0, 1, 2]


def test_view_negative_beyond_start():
    assert Stream([1, 2]).view(-5).to_list() == [1, 2]
    assert Stream([1, 2]).view(0, -5).to_list() == []


# ### sliding window ###
def test_sliding_window():
    assert Stream("ABCDEFG").sliding_window(4).to_list() == [
        ("A", "B", "C", "D"),
        ("B", "C", "D", "E"),
        ("C", "D", "E", "F"),
        ("D", "E", "F", "G"),
    ]


def test_sliding_window_after_intermediate_ops():
    assert Stream.of(1, 2, 3, 4, 5, 6, 7).map(lambda x: x).sliding_window(4).to_list() == [
        (1, 2, 3, 4),
        (2, 3, 4, 5),
        (3, 4, 5, 6),
        (4, 5, 6, 7),
    ]
    assert Stream.of(1, 2, 3, 4, 5, 6, 7, 8).filter(lambda x: x % 2 == 0).sliding_window(3).to_list() == [
        (2, 4, 6),
        (4, 6, 8),
    ]


def test_sliding_window_empty_collection():
    assert Stream.empty().sliding_window(2).to_list() == []


def test_sliding_window_boundaries():
    assert Stream.of(1, 2, 3).sliding_window(1).to_list() == [(1,), (2,), (3,)]
    assert Stream.of(1, 2, 3).sliding_window(3).to_list() == [(1, 2, 3)]
    assert Stream.of(1, 2, 3).sliding_window(5).to_list() == []


@pytest.mark.parametrize("n", [0, -1])
def test_sliding_window_invalid_count(n):
    with pytest.raises(ValueError) as e:
        Stream("ABCD").sliding_window(n).to_list()
    assert str(e.value) == "Window size must be at least 1"


def test_subslices():
    assert Stream("ABCD").subslices().to_list() == [
        "A",
        "AB",
        "ABC",
        "ABCD",
        "B",
        "BC",
        "BCD",
        "C",
        "CD",
        "D",
    ]


def test_subslices_empty_collection():
    assert Stream.empty().subslices().to_list() == []


def test_subslices_after_intermediate_ops():
    expected = Stream(list("ABCD")).subslices().to_list()
    assert Stream("ABCD").map(lambda x: x).subslices().to_list() == expected
    assert Stream("ABCD").filter(lambda x: True).subslices().to_list() == expected


def test_subslices_deque():
    assert Stream(deque([1, 2])).subslices().to_list() == [[1], [1, 2], [2]]


def test_partition():
    assert Stream(range(10)).partition(lambda x: x % 2 != 0).map(lambda x: list(x)).to_list() == [
        [1, 3, 5, 7, 9],
        [0, 2, 4, 6, 8],
    ]


def test_round_robin():
    assert Stream(["ABC", "D", "EF"]).round_robin().to_list() == ["A", "D", "E", "B", "F", "C"]


def test_round_robin_empty_collection():
    assert Stream.empty().round_robin().to_list() == []


def test_round_robin_after_intermediate_ops():
    expected = ["A", "D", "E", "B", "F", "C"]
    assert Stream(["ABC", "D", "EF"]).map(lambda x: x).round_robin().to_list() == expected
    assert Stream(["ABC", "D", "EF", ""]).filter(lambda x: x).round_robin().to_list() == expected


def test_grouper_fill():
    assert Stream("ABCDEFG").grouper(3, incomplete="fill", fill_value="x").to_list() == [
        ("A", "B", "C"),
        ("D", "E", "F"),
        ("G", "x", "x"),
    ]


def test_grouper_default_incomplete():
    assert Stream("ABCDEFG").grouper(3, fill_value="x").to_list() == [
        ("A", "B", "C"),
        ("D", "E", "F"),
        ("G", "x", "x"),
    ]


def test_grouper_default_fillvalue():
    assert Stream("ABCDEFG").grouper(3).to_list() == [
        ("A", "B", "C"),
        ("D", "E", "F"),
        ("G", None, None),
    ]


def test_grouper_strict():
    with pytest.raises(ValueError) as e:
        Stream("ABCDEFG").grouper(3, incomplete="strict").to_list()
    assert str(e.value) == "zip() argument 2 is shorter than argument 1"


def test_grouper_ignore():
    assert Stream("ABCDEFG").grouper(3, incomplete="ignore").to_list() == [
        ("A", "B", "C"),
        ("D", "E", "F"),
    ]


@pytest.mark.parametrize("n", [0, -1])
def test_grouper_invalid_count(n):
    with pytest.raises(ValueError) as e:
        Stream("ABCD").grouper(n)
    assert str(e.value) == "Group size must be at least 1"


def test_grouper_invalid_incomplete_flag():
    with pytest.raises(ValueError) as e:
        Stream("ABCDEFG").grouper(3, incomplete="foo").to_list()
    assert str(e.value) == "Invalid incomplete flag 'foo', expected: 'fill', 'strict', or 'ignore'"


# ### unique ###
def test_unique():
    assert Stream([[1, 2], [3, 4], [1, 2]]).unique().to_list() == [[1, 2], [3, 4]]


def test_unique_reverse():
    assert Stream([[1, 2], [3, 4], [1, 2]]).unique(reverse=True).to_list() == [[3, 4], [1, 2]]


def test_unique_custom_key(Foo):
    foo = Foo("foo", 1)
    bar = Foo("bar", 2)
    fizz = Foo("fizz", 3)
    buzz = Foo("buzz", 4)
    coll = [foo, bar, fizz, buzz, foo, bar]
    assert Stream(coll).unique(key=lambda x: x.num).to_dict(lambda x: (x.name, x.num)) == {
        "foo": 1,
        "bar": 2,
        "fizz": 3,
        "buzz": 4,
    }


def test_unique_custom_key_reversed(Foo):
    foo = Foo("foo", 1)
    bar = Foo("bar", 2)
    fizz = Foo("fizz", 3)
    buzz = Foo("buzz", 4)
    coll = [foo, bar, fizz, buzz, foo, bar]
    assert Stream(coll).unique(key=lambda x: x.num, reverse=True).to_list() == [
        buzz,
        fizz,
        bar,
        foo,
    ]


def test_unique_just_seen():
    assert Stream("AAAABBBCCDAABBB").unique_just_seen().to_list() == ["A", "B", "C", "D", "A", "B"]


def test_unique_just_seen_custom_key():
    assert Stream("ABBcCAD").unique_just_seen(key=str.casefold).to_list() == [
        "A",
        "B",
        "c",
        "A",
        "D",
    ]


def test_unique_just_seen_empty_collection():
    assert Stream([]).unique_just_seen().to_list() == []


def test_unique_ever_seen():
    assert Stream("AAAABBBCCDAABBB").unique_ever_seen().to_list() == ["A", "B", "C", "D"]


def test_unique_ever_seen_custom_key():
    assert Stream("ABBcCAD").unique_ever_seen(key=str.casefold).to_list() == ["A", "B", "c", "D"]


# ### find_indices ###
def test_find_indices():
    assert Stream("AABCADEAF").find_indices("A").to_list() == [0, 1, 4, 7]


def test_find_indices_custom_start():
    assert Stream("AABCADEAF").find_indices(value="A", start=3).to_list() == [4, 7]


def test_find_indices_custom_stop():
    assert Stream("AABCADEAF").find_indices(value="A", stop=5).to_list() == [0, 1, 4]


def test_find_indices_invalid_start():
    with pytest.raises(ValueError):
        Stream("AABCADEAF").find_indices("A", start=-1)


def test_integrate_handles_missing_signature(monkeypatch):
    def no_signature(_func):
        raise ValueError("no signature")

    # patch the name bound in the mixin (from inspect import signature), not inspect.signature
    monkeypatch.setattr("pyrio.iterators.itertools_mixin.signature", no_signature)
    assert Stream.empty().count(start=10, step=2).limit(3).to_list() == [10, 12, 14]
