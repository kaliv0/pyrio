import io
import json
from contextlib import redirect_stdout
from operator import itemgetter

import pytest

from pyrio import DictItem, Optional, Stream
from pyrio.exceptions import IllegalStateError, NoneTypeError, UnsupportedTypeError

NON_NUMBER_ELEMENTS = [
    ("a", "b"),
    (1, 2, "three", 4),
    (1, None, 2),
    (None, None, None),
]


def test_stream():
    assert Stream([1, 2, 3])._iterable == [1, 2, 3]


def test_stream_from_none():
    with pytest.raises(NoneTypeError) as e:
        Stream(None)
    assert str(e.value) == "Cannot create Stream from None"


def test_stream_of():
    assert Stream.of(1, 2, 3)._iterable == (1, 2, 3)


def test_stream_of_nullable():
    assert Stream.of_nullable(None).len() == 0

    nonempty_stream = Stream.of_nullable([1, 2, 3])
    assert nonempty_stream.len() != 0
    assert nonempty_stream._iterable == [1, 2, 3]


def test_empty_stream():
    assert Stream.empty().len() == 0


def test_iterate():
    assert Stream.iterate(0, lambda x: x + 1).limit(5).to_list() == [0, 1, 2, 3, 4]


def test_iterate_skip():
    assert Stream.iterate(0, lambda x: x + 1).skip(5).limit(5).to_list() == [5, 6, 7, 8, 9]


def test_iterate_with_predicate():
    assert Stream.iterate(0, lambda x: x + 1, lambda x: x < 5).to_list() == [0, 1, 2, 3, 4]
    assert Stream.iterate(0, lambda x: x + 1, lambda x: x < 0).to_list() == []


def test_generate():
    assert Stream.generate(lambda: 42).limit(3).to_list() == [42, 42, 42]


def test_constant():
    assert Stream.constant(8).limit(3).to_list() == [8, 8, 8]


def test_range():
    assert Stream.from_range(0, 10).to_list() == [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
    assert Stream.from_range(0, 10, 3).to_list() == [0, 3, 6, 9]
    assert Stream.from_range(10, -1, -2).to_list() == [10, 8, 6, 4, 2, 0]


def test_iterable_from_string():
    json_str = '{"Name": "Jennifer Smith", "Phone": "555-123-4568", "Email": "jen123@gmail.com"}'
    json_map = json.loads(json_str)
    assert Stream(json_map).filter(lambda x: len(x.key) < 6).map(lambda x: x.key).to_tuple() == (
        "Name",
        "Phone",
        "Email",
    )
    assert Stream(json_map).map(lambda x: f"***{x.value}***").to_tuple() == (
        "***Jennifer Smith***",
        "***555-123-4568***",
        "***jen123@gmail.com***",
    )


def test_empty_json_from_string():
    empty_json = "{}"
    assert Stream(json.loads(empty_json)).to_tuple() == ()


def test_filter():
    assert Stream([1, 2, 3, 4, 5, 6]).filter(lambda x: x % 2 == 0).to_list() == [2, 4, 6]


def test_map():
    assert Stream([1, 2, 3]).map(str).to_list() == ["1", "2", "3"]


def test_map_lambda():
    assert Stream([1, 2, 3]).map(lambda x: x + 5).to_list() == [6, 7, 8]


def test_map_dict():
    assert Stream({"x": 1, "y": 2}).map(lambda x: x.key + str(x.value)).to_list() == ["x1", "y2"]


def test_filter_map():
    assert Stream([None, "foo", "", "bar"]).filter_map(str.upper).to_list() == ["FOO", "", "BAR"]


def test_filter_map_discard_falsy():
    assert Stream.of(None, "foo", "", "bar", 0, []).filter_map(str.upper, discard_falsy=True).to_list() == [
        "FOO",
        "BAR",
    ]


def test_reduce():
    assert Stream([1, 2, 3]).reduce(lambda acc, val: acc + val, identity=3).get() == 9


def test_reduce_no_identity_provided():
    assert Stream([1, 2, 3]).reduce(lambda acc, val: acc + val).get() == 6


def test_reduce_empty_collection():
    assert Stream([]).reduce(lambda acc, val: acc + val).is_empty()


def test_reduce_on_iterator():
    # NB: iterator has no len()
    assert Stream(iter([1, 2, 3, 4])).reduce(lambda acc, val: acc + val).get() == 10


def test_reduce_on_iterator_with_identity():
    assert Stream(iter([1, 2, 3])).reduce(lambda acc, val: acc + val, identity=10).get() == 16


def test_reduce_on_empty_iterator():
    assert Stream(iter([])).reduce(lambda acc, val: acc + val).is_empty()


def test_reduce_on_empty_iterator_with_identity():
    assert Stream(iter([])).reduce(lambda acc, val: acc + val, identity=42).get() == 42


def test_reduce_on_single_element_iterator():
    assert Stream(iter([5])).reduce(lambda acc, val: acc + val).get() == 5


def test_for_each():
    f = io.StringIO()
    with redirect_stdout(f):
        Stream([1, 2, 3, 4]).for_each(lambda x: print(f"{'#' * x} ", end=""))
    assert f.getvalue() == "# ## ### #### "


def test_from_range_invalid_step():
    with pytest.raises(ValueError):
        Stream.from_range(0, 3, 0)


def test_enumerate():
    iterable = ["x", "y", "z"]
    assert Stream(iterable).enumerate().to_list() == [(0, "x"), (1, "y"), (2, "z")]
    assert Stream(iterable).enumerate(start=1).to_list() == [(1, "x"), (2, "y"), (3, "z")]


def test_peek():
    f = io.StringIO()
    with redirect_stdout(f):
        result = (
            Stream([1, 2, 3, 4])
            .filter(lambda x: x > 2)
            .peek(lambda x: print(f"{x} ", end=""))
            .map(lambda x: x * 20)
            .to_list()
        )
    assert f.getvalue() == "3 4 "
    assert result == [60, 80]


# ### skip ###
def test_skip():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).skip(7).to_tuple() == (8, 9, 10)


def test_skip_empty():
    assert Stream.empty().skip(3).to_tuple() == ()


def test_skip_bigger_than_stream_count():
    assert Stream([1, 2]).skip(5).to_tuple() == ()


def test_skip_negative_count():
    with pytest.raises(ValueError) as e:
        Stream([1, 2]).skip(-5).to_tuple()
    assert str(e.value) == "Skip count cannot be negative"


# ### limit ###
def test_limit():
    assert Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).limit(3).to_tuple() == (1, 2, 3)


def test_limit_empty():
    assert Stream.empty().limit(3).to_tuple() == ()


def test_limit_bigger_than_stream_count():
    assert Stream([1, 2]).limit(5).to_tuple() == (1, 2)


def test_limit_negative_count():
    with pytest.raises(ValueError) as e:
        Stream([1, 2]).limit(-5).to_tuple()
    assert str(e.value) == "Limit count cannot be negative"


def test_head():
    assert (
        Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).limit(3).to_tuple()
        == Stream([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).head(3).to_tuple()
    )


def test_head_negative_count():
    with pytest.raises(ValueError) as e:
        Stream([1, 2]).head(-5).to_tuple()
    assert str(e.value) == "Head count cannot be negative"


# ### tail ###
def test_tail():
    assert Stream.of(1, 2, 3, 4).tail(2).to_list() == [3, 4]


def test_tail_empty():
    assert Stream.empty().tail(3).to_tuple() == ()


def test_tail_bigger_than_stream_count():
    assert Stream([1, 2]).tail(5).to_tuple() == (1, 2)


def test_tail_negative_count():
    with pytest.raises(ValueError) as e:
        Stream([1, 2]).tail(-5).to_tuple()
    assert str(e.value) == "Tail count cannot be negative"


# ### concat ###
def test_concat():
    assert Stream.of(1, 2, 3).concat(Stream.of(4, 5, 6)).to_list() == [1, 2, 3, 4, 5, 6]
    assert Stream([1, 2, 3]).concat([4, 5]).to_list() == [1, 2, 3, 4, 5]
    assert Stream(range(1, 4)).concat([4, 5, 6]).to_list() == [1, 2, 3, 4, 5, 6]
    assert Stream([1, 2, 3]).concat(range(4, 7)).to_list() == [1, 2, 3, 4, 5, 6]


def test_concat_empty():
    assert Stream.empty().concat(Stream.of(1, 2, 3)).to_list() == [1, 2, 3]
    assert Stream.concat(Stream.empty(), Stream.empty()).to_list() == []


def test_concat_linear_collections():
    assert Stream((1, 2, 3)).concat([5, 6]).to_list() == [1, 2, 3, 5, 6]
    assert Stream([1, 2, 3]).concat([(5, 6), [8]]).to_list() == [1, 2, 3, (5, 6), [8]]
    assert Stream([1, 2, 3]).concat([(5, 6), [8]]).flatten().to_list() == [1, 2, 3, 5, 6, 8]
    # hacky but works as Stream.of() is passed as self
    assert Stream.concat(Stream.of(1, 2, 3)).concat((5, 6), {7}).to_list() == [1, 2, 3, 5, 6, 7]


def test_concat_dicts_to_stream():
    first_dict = {"x": 1, "y": 2}
    second_dict = {"p": 33, "q": 44, "r": 55}
    items_list = [
        DictItem(key="x", value=1),
        DictItem(key="y", value=2),
        DictItem(key="p", value=33),
        DictItem(key="q", value=44),
        DictItem(key="r", value=55),
    ]
    assert Stream.empty().concat(first_dict, second_dict).to_list() == items_list
    assert Stream(first_dict).concat(Stream(second_dict)).to_list() == items_list
    assert Stream(first_dict).concat(second_dict).to_list() == items_list

    assert Stream.concat(Stream.empty(), second_dict).to_list() == [
        DictItem(key="p", value=33),
        DictItem(key="q", value=44),
        DictItem(key="r", value=55),
    ]
    assert Stream(first_dict).concat(Stream(second_dict)).to_dict(lambda x: (x.key, x.value)) == {
        "x": 1,
        "y": 2,
        "p": 33,
        "q": 44,
        "r": 55,
    }
    assert Stream(first_dict).concat(Stream(second_dict)).to_dict(lambda x: x) == {
        "x": 1,
        "y": 2,
        "p": 33,
        "q": 44,
        "r": 55,
    }


def test_concat_raises_non_iterable():
    with pytest.raises(TypeError) as e:
        Stream([1, 2, 3]).concat(5).to_list()
    assert str(e.value) == "'int' object is not iterable"


# ### prepend ###
def test_prepend_collection():
    assert Stream([2, 3, 4]).prepend([1]).to_list() == [1, 2, 3, 4]
    assert Stream([2, 3, 4]).prepend((0, 1)).to_list() == [0, 1, 2, 3, 4]
    assert Stream([3, 4, 5]).prepend(([0, 1], 2)).to_list() == [[0, 1], 2, 3, 4, 5]
    assert Stream([3, 4, 5]).prepend(Stream.of([0, 1], 2)).to_list() == [[0, 1], 2, 3, 4, 5]


def test_prepend_dict():
    second_dict = {"x": 3, "y": 4}
    first_dict = {"a": 1, "b": 2}
    items_list = [
        DictItem(key="a", value=1),
        DictItem(key="b", value=2),
        DictItem(key="x", value=3),
        DictItem(key="y", value=4),
    ]
    # two streams of dicts
    assert Stream(second_dict).prepend(Stream(first_dict)).to_list() == items_list
    # dict to stream of dict
    assert Stream(second_dict).prepend(first_dict).to_list() == items_list

    assert Stream(second_dict).prepend(first_dict).filter(lambda x: x.value % 2 == 0).map(
        lambda x: x.key
    ).to_list() == ["b", "y"]


# ### flat ###
def test_flat_map():
    assert Stream([[1, 2], [3, 4], [5]]).flat_map(lambda x: Stream(x)).to_list() == [1, 2, 3, 4, 5]


def test_flat_map_raises():
    with pytest.raises(TypeError) as e:
        assert Stream([[1, 2], 3]).flat_map(lambda x: Stream(x)).to_list()
    assert str(e.value) == "'int' object is not iterable"


def test_flatten():
    assert Stream([[1, 2], [3, 4], [5]]).flatten().to_list() == [1, 2, 3, 4, 5]


def test_flatten_empty():
    assert Stream([[], [1, 2]]).flatten().to_list() == [1, 2]


def test_flatten_no_nested_levels():
    assert Stream([1, 2]).flatten().to_list() == [1, 2]


def test_flatten_multiple_levels():
    assert Stream([[[1, 2], [3, 4]], [5, 6], [7]]).flatten().to_list() == [1, 2, 3, 4, 5, 6, 7]


def test_flatten_strings():
    assert Stream([["abc"], "x", "y", "z"]).flatten().to_list() == ["abc", "x", "y", "z"]


@pytest.mark.parametrize(
    "max_depth, expected",
    [
        (0, [1, [2, [3, [4]]]]),
        (1, [1, 2, [3, [4]]]),
        (2, [1, 2, 3, [4]]),
        (10, [1, 2, 3, 4]),
        (None, [1, 2, 3, 4]),
    ],
)
def test_flatten_max_depth(max_depth, expected):
    assert Stream([1, [2, [3, [4]]]]).flatten(max_depth).to_list() == expected


def test_flatten_negative_max_depth():
    with pytest.raises(ValueError) as e:
        Stream([[1]]).flatten(max_depth=-1)
    assert str(e.value) == "Flatten depth cannot be negative"


# ### ###
def test_distinct():
    assert Stream([1, 1, 2, 2, 2, 3]).distinct().to_list() == [1, 2, 3]


def test_distinct_with_selector(Foo):
    fizz = Foo("fizz", 1)
    buzz = Foo("buzz", 2)
    foo = Foo("foo", 1)
    bar = Foo("bar", 1)
    baz = Foo("baz", 2)
    qux = Foo("qux", 3)
    assert Stream([fizz, buzz, foo, bar, baz, qux]).distinct(selector=lambda x: x.num).to_list() == [
        fizz,
        buzz,
        qux,
    ]


def test_distinct_with_selector_for_multiple_properties(Bar):
    fizz = Bar("fizz", "A", 1)
    buzz = Bar("buzz", "B", 2)
    foo = Bar("foo", "A", 3)
    bar = Bar("bar", "C", 1)
    baz = Bar("baz", "B", 1)
    qux = Bar("qux", "B", 2)
    assert Stream([fizz, buzz, foo, bar, baz, qux]).distinct(
        selector=lambda x: (x.rank, x.level)
    ).to_list() == [fizz, buzz, foo, bar, baz]


def test_len_sized_collection():
    # hits len(self._iterable) fast path
    assert Stream([1, 2, 3, 4]).len() == 4
    assert Stream.of(1, 2, 3).len() == 3


def test_len_after_intermediate_ops():
    # hits sum(1 for _) fallback
    assert Stream.of(1, 2, 3, 4, 5).map(lambda x: x).filter(lambda x: x > 2).len() == 3


def test_len_empty_collection():
    assert Stream([]).len() == 0
    assert Stream.empty().len() == 0


# ### ###
def test_sum():
    assert Stream.of(1, 2, 3, 4).sum() == 10


def test_sum_empty_collection():
    assert Stream([]).sum() == 0
    assert Stream.empty().sum() == 0


def test_sum_on_iterator():
    assert Stream(iter([1, 2, 3, 4])).sum() == 10


def test_sum_with_floats():
    assert Stream.of(1.5, 2.5, 3.0).sum() == 7.0


@pytest.mark.parametrize("elements", NON_NUMBER_ELEMENTS)
def test_sum_non_number_elements_raises(elements):
    with pytest.raises(ValueError) as e:
        Stream.of(*elements).sum()
    assert str(e.value) == "Cannot apply 'sum()' on non-number elements"


def test_average():
    assert Stream.of(1, 2, 3, 4, 5).average() == Optional.of(3.0)


def test_average_empty_collection():
    assert Stream([]).average() == Optional.empty()
    assert Stream.empty().average() == Optional.empty()


def test_average_on_iterator():
    assert Stream(iter([1, 2, 3, 4, 5])).average() == Optional.of(3.0)


def test_average_with_floats():
    assert Stream.of(1.0, 2.0, 3.0).average() == Optional.of(2.0)


@pytest.mark.parametrize("elements", NON_NUMBER_ELEMENTS)
def test_average_non_number_elements_raises(elements):
    with pytest.raises(ValueError) as e:
        Stream.of(*elements).average()
    assert str(e.value) == "Cannot apply 'average()' on non-number elements"


# ### ###
def test_take_while():
    assert Stream.of("adam", "aman", "ahmad", "hamid", "muhammad", "aladdin").take_while(
        lambda x: x[0] == "a"
    ).to_list() == ["adam", "aman", "ahmad"]


def test_take_while_no_elements():
    assert (
        Stream.of("adam", "aman", "ahmad", "hamid", "muhammad", "aladdin")
        .take_while(lambda x: x[0] == "xyz")
        .to_list()
        == []
    )


def test_drop_while():
    assert Stream.of("adam", "aman", "ahmad", "hamid", "muhammad", "aladdin").drop_while(
        lambda x: x[0] == "a"
    ).to_list() == ["hamid", "muhammad", "aladdin"]


def test_drop_while_no_elements():
    assert Stream.of("adam", "aman", "ahmad", "hamid", "muhammad", "aladdin").drop_while(
        lambda x: x[0] == "xyz"
    ).to_list() == ["adam", "aman", "ahmad", "hamid", "muhammad", "aladdin"]


def test_take_first():
    assert Stream.of(1, 2, 3, 4, 5).take_first().get() == 1
    assert Stream({"a": 1, "b": 2}).take_first().get() == DictItem(key="a", value=1)

    assert Stream.empty().take_first().is_empty()
    assert Stream([]).take_first().is_empty()

    assert Stream([]).take_first(default=33).get() == 33


def test_take_last():
    assert Stream.of(1, 2, 3, 4, 5).take_last().get() == 5
    assert Stream({"a": 1, "b": 2}).take_last().get() == DictItem(key="b", value=2)

    assert Stream.empty().take_last().is_empty()
    assert Stream([]).take_last().is_empty()

    assert Stream([]).take_last(default=33).get() == 33


def test_take_last_on_iterator():
    assert Stream(iter([1, 2, 3, 4, 5])).take_last().get() == 5


def test_take_last_on_empty_iterator():
    assert Stream(iter([])).take_last().is_empty()


def test_take_last_on_empty_iterator_with_default():
    assert Stream(iter([])).take_last(default=99).get() == 99


def test_take_last_on_single_element_iterator():
    assert Stream(iter([42])).take_last().get() == 42


# ### sort ###
def test_sort():
    assert Stream.of(3, 5, 2, 1).map(lambda x: x * 10).sort().to_list() == [10, 20, 30, 50]


def test_sort_reverse():
    assert Stream.of(3, 5, 2, 1).map(lambda x: x * 10).sort(reverse=True).to_list() == [
        50,
        30,
        20,
        10,
    ]


def test_sort_comparator_function():
    assert Stream.of(3, 5, 2, 1).map(lambda x: (str(x), x * 10)).sort(itemgetter(1)).to_list() == [
        ("1", 10),
        ("2", 20),
        ("3", 30),
        ("5", 50),
    ]


def test_sort_multiple_keys():
    assert Stream.of((3, 30), (2, 30), (2, 20), (1, 20), (1, 10)).sort(lambda x: (x[0], x[1])).to_list() == [
        (1, 10),
        (1, 20),
        (2, 20),
        (2, 30),
        (3, 30),
    ]


def test_sort_dict_item_key_of_value_of():
    data = {"c": 1, "a": 3, "b": 2}
    assert (Stream(data).sort(DictItem.value_of, reverse=True).map(DictItem.key_of).to_list()) == [
        "a",
        "b",
        "c",
    ]


def test_sort_comparator_and_reverse():
    assert Stream.of(3, 5, 2, 1).map(lambda x: (str(x), x * 10)).sort(
        itemgetter(1), reverse=True
    ).to_list() == [
        ("5", 50),
        ("3", 30),
        ("2", 20),
        ("1", 10),
    ]


# ### reverse ###
def test_reverse():
    assert Stream.of(3, 5, 2, 1).map(lambda x: x * 10).reverse().to_list() == [
        50,
        30,
        20,
        10,
    ]


def test_reverse_with_custom_comparator():
    assert Stream.of(3, 5, 2, 1).map(lambda x: (str(x), x * 10)).reverse(itemgetter(1)).to_list() == [
        ("5", 50),
        ("3", 30),
        ("2", 20),
        ("1", 10),
    ]


# ### ###
def test_complex_pipeline():
    assert Stream.of(3, 5, 2, 1).map(lambda x: (str(x), x * 10)).sort(itemgetter(1), reverse=True).to_dict(
        lambda x: (x[0], x[1])
    ) == {"5": 50, "3": 30, "2": 20, "1": 10}


def test_reusing_stream():
    stream = Stream.of(1, 2, 3)
    assert stream._is_consumed is False

    result = stream.map(str).to_list()
    assert result == ["1", "2", "3"]
    assert stream._is_consumed

    with pytest.raises(IllegalStateError) as e:
        stream.map(lambda x: x * 10).to_list()
    assert str(e.value) == "Stream object already consumed"


def test_len_marks_stream_consumed():
    stream = Stream((x for x in [1, 2, 3]))
    assert stream.len() == 3
    assert stream._is_consumed
    with pytest.raises(IllegalStateError):
        stream.to_list()


def test_closing_stream_before_iterator_is_read():
    stream = Stream([1, 2, 3])
    iterator = iter(stream)
    stream.close()

    with pytest.raises(IllegalStateError) as e:
        next(iterator)
    assert str(e.value) == "Stream object already consumed"


def test_stream_close():
    stream = Stream.of(1, 2, 3)
    assert stream._is_consumed is False

    stream.close()
    assert stream._is_consumed


def test_stream_on_close_callback():
    f = io.StringIO()
    with redirect_stdout(f):
        result = (
            Stream([1, 2, 3, 4])
            .on_close(lambda: print("It was an honor", end=""))
            .peek(lambda x: print(f"{'#' * x} ", end=""))
            .map(lambda x: x * 2)
            .to_list()
        )
    assert result == [2, 4, 6, 8]
    assert f.getvalue() == "# ## ### #### It was an honor"


def test_stream_on_close_handler_is_not_callable():
    with pytest.raises(TypeError) as e:
        Stream.of(1, 2, 3).on_close("foo").to_list()
    assert str(e.value) == "'foo' is not callable"


def test_stream_on_close_callback_using_pointer_to_enclosing_scope(Flag):
    flag = Flag()
    result = Stream([1, 2, 3, 4]).on_close(flag.flip).map(lambda x: x * 2).to_list()
    assert result == [2, 4, 6, 8]
    assert flag.value is True


def test_no_op_if_stream_alerady_closed():
    i = 0

    def increment():
        nonlocal i
        i += 1

    stream = Stream([1, 2, 3, 4])
    result = stream.on_close(increment).map(lambda x: x * 2).to_list()
    stream.close()
    assert result == [2, 4, 6, 8]
    assert i == 1


def test_cleanup_callback_on_close():
    stream = Stream([1, 2, 3, 4])
    stream.on_close(lambda: print("foo bar")).map(lambda x: x * 2).to_list()
    assert stream._is_consumed
    assert stream._on_close_handlers == []


def test_on_close_handlers_run_lifo():
    order = []
    (Stream.of(1).on_close(lambda: order.append("first")).on_close(lambda: order.append("second")).to_list())
    assert order == ["second", "first"]


def test_on_close_runs_remaining_handlers_when_one_raises():
    order = []

    def older():
        order.append("older")

    def newer():
        order.append("newer")
        raise ValueError("boom")

    stream = Stream.of(1).on_close(older).on_close(newer)
    with pytest.raises(ValueError, match="boom"):
        stream.to_list()

    assert order == ["newer", "older"]
    assert stream._is_consumed


def test_on_close_exception_group_when_multiple_handlers_raise():
    def older():
        raise ValueError("older")

    def newer():
        raise RuntimeError("newer")

    stream = Stream.of(1).on_close(older).on_close(newer)
    with pytest.raises(ExceptionGroup) as exc_info:
        stream.to_list()

    errors = exc_info.value.exceptions
    assert len(errors) == 2
    assert isinstance(errors[0], RuntimeError) and str(errors[0]) == "newer"
    assert isinstance(errors[1], ValueError) and str(errors[1]) == "older"
    assert stream._is_consumed


def test_terminal_closes_even_on_error(Flag):
    def boom(_):
        raise ValueError("boom")

    flag = Flag()
    stream = Stream.of(1, 2, 3).on_close(flag.flip)
    with pytest.raises(ValueError, match="boom"):
        stream.for_each(boom)

    assert flag.value is True
    assert stream._is_consumed
    with pytest.raises(IllegalStateError):
        stream.to_list()


def test_for_loop_runs_on_close(Flag):
    flag = Flag()
    stream = Stream.of(1, 2, 3).on_close(flag.flip)
    assert flag.value is False

    for _ in stream:
        ...

    assert flag.value is True
    assert stream._is_consumed


def test_for_loop_on_consumed_raises():
    stream = Stream.of(1, 2, 3)
    stream.to_list()
    with pytest.raises(IllegalStateError):
        for _ in stream:
            ...


def test_compare_with():
    assert Stream([1, 2]).compare_with(Stream([1, 2]))
    assert Stream([1, 2]).compare_with(Stream([2, 1])) is False
    assert Stream([1, 2]).compare_with(Stream([3, 4])) is False
    assert Stream([1, 2]).compare_with(Stream([1, 2, 3])) is False
    assert Stream([1, 2, 3]).compare_with(Stream([1, 2])) is False
    assert Stream([]).compare_with(Stream([]))
    assert Stream([1, 2]).compare_with([1, 2])
    assert Stream([1, 2]).compare_with((1, 2))
    assert Stream([1, 2]).compare_with([1, 2, 3]) is False
    assert Stream([1, 2, 3]).compare_with((1, 2)) is False


def test_compare_with_custom_key(Foo):
    fizz = Foo("fizz", 1)
    buzz = Foo("buzz", 2)
    comparator = lambda x, y: x.num == y.num  # noqa

    assert Stream([fizz, buzz]).compare_with(Stream([fizz, buzz]), comparator)
    assert Stream([Foo("a", 1), Foo("b", 2)]).compare_with(Stream([Foo("c", 1), Foo("d", 2)]), comparator)
    assert Stream([buzz, fizz]).compare_with(Stream([fizz, buzz]), comparator) is False
    assert Stream([fizz, buzz]).compare_with(Stream([buzz]), comparator) is False


def test_compare_with_closes_other_stream():
    other = Stream([1, 2, 3])
    assert Stream([1, 2, 3]).compare_with(other)
    assert other._is_consumed

    # stops at the first difference
    other = Stream([1, 2, 3])
    assert Stream([5, 2, 3]).compare_with(other) is False
    assert other._is_consumed


def test_compare_with_consumed_stream():
    other = Stream([1, 2, 3])
    other.to_list()

    with pytest.raises(IllegalStateError) as e:
        Stream([1, 2, 3]).compare_with(other)
    assert str(e.value) == "Stream object already consumed"


def test_quantify():
    assert Stream([2, 3, 4, 5, 6]).quantify(predicate=lambda x: x % 2 == 0) == 3


def test_quantify_default_predicate():
    assert Stream([None, 1, "", 3, 0]).quantify() == 2


# ### find ###
def test_find_first():
    assert Stream.of(1, 2, 3, 4).filter(lambda x: x % 2 == 0).find_first().get() == 2


def test_find_first_with_predicate():
    assert Stream.of(1, 2, 3, 4).find_first(lambda x: x % 2 == 0).get() == 2
    assert Stream.of(0, None, 1).find_first(lambda x: x is not None and x != 0).get() == 1
    assert Stream.of(1, 2, 3, 4).find_first(lambda x: x > 10).is_empty()


def test_find_first_in_empty_stream():
    result = Stream.empty().find_first()
    assert isinstance(result, Optional)
    assert result.is_empty()


@pytest.mark.parametrize(
    "elements",
    [
        (0, None, 1),
        ("", "a"),
        (False, True),
        (None, 1),
        (1, 2, 3),
        (),
    ],
)
def test_find_first_without_predicate_matches_take_first(elements):
    assert Stream.of(*elements).find_first() == Stream.of(*elements).take_first()


# ### match ###
def test_any_match():
    assert Stream.of(1, 2, 3, 4).any_match(lambda x: x > 2)


def test_any_match_false():
    assert Stream.of(1, 2, 3, 4).any_match(lambda x: x > 10) is False


def test_any_match_empty():
    assert Stream.empty().any_match(lambda x: x > 10) is False


def test_all_match():
    assert Stream.of(1, 2, 3, 4).all_match(lambda x: x > 0)


def test_all_match_false():
    assert Stream.of(1, 2, 3, 4).all_match(lambda x: x > 10) is False


def test_all_match_empty():
    assert Stream.empty().all_match(lambda x: x > 10)


def test_none_match():
    assert Stream.of(1, 2, 3, 4).none_match(lambda x: x < 0)


def test_none_match_false():
    assert Stream.of(1, 2, 3, 4).none_match(lambda x: x < 10) is False


def test_none_match_empty():
    assert Stream.empty().none_match(lambda x: x > 10)


def test_none_match_partial_match():
    assert Stream.of(1, 2, 3, 4).none_match(lambda x: x > 2) is False


def test_none_match_all_match():
    assert Stream.of(1, 2, 3, 4).none_match(lambda x: x > 0) is False


def test_none_match_single_match():
    assert Stream.of(1, 2, 3, 4).none_match(lambda x: x == 4) is False


# ### min ###
def test_min():
    assert Stream.of(2, 1, 3, 4).min().get() == 1


def test_min_comparator():
    assert Stream.of("20", "101", "50").min(comparator=int).get() == "20"


def test_min_empty():
    result = Stream.empty().min()
    assert isinstance(result, Optional)
    assert result.is_empty()


def test_min_default_value():
    assert Stream.empty().min(default="foo").get() == "foo"
    assert Stream.empty().min(default="foo").get() == Stream.empty().min().or_else("foo")


def test_min_objects(Foo):
    fizz = Foo("fizz", 1)
    buzz = Foo("buzz", 2)
    coll = [fizz, buzz]
    assert Stream(coll).min(lambda x: x.num).get() is fizz


# ### max ###
def test_max():
    assert Stream.of(2, 1, 3, 4).max().get() == 4


def test_max_comparator():
    assert Stream.of("20", "101", "50").max(comparator=int).get() == "101"


def test_max_empty():
    result = Stream.empty().max()
    assert isinstance(result, Optional)
    assert result.is_empty()


def test_max_default_value():
    assert Stream.empty().max(default="foo").get() == "foo"
    assert Stream.empty().max(default="foo").get() == Stream.empty().max().or_else("foo")


def test_max_objects(Foo):
    fizz = Foo("fizz", 1)
    buzz = Foo("buzz", 2)
    coll = [fizz, buzz]
    assert Stream(coll).max(lambda x: x.num).get() is buzz


# ### collectors ###
def test_to_list():
    result = Stream((1, 2, 3)).to_list()
    assert result == [1, 2, 3]
    assert type(result) is list


def test_to_tuple():
    result = Stream([1, 2, 3]).to_tuple()
    assert result == (1, 2, 3)
    assert type(result) is tuple


def test_to_set():
    result = Stream([1, 2, 2, 3, 3, 3]).to_set()
    assert result == {1, 2, 3}
    assert type(result) is set


def test_to_dict(Foo):
    coll = [Foo("fizz", 1), Foo("buzz", 2)]
    assert Stream(coll).to_dict(lambda x: (x.name, x.num)) == {"fizz": 1, "buzz": 2}


def test_to_dict_via_dict_items(Foo):
    first_dict = {"x": 1, "y": 2}
    second_dict = {"p": 33, "q": 44, "r": None}
    assert Stream(first_dict).concat(Stream(second_dict)).to_dict(
        lambda x: DictItem(x.key, x.value or 0)
    ) == {
        "x": 1,
        "y": 2,
        "p": 33,
        "q": 44,
        "r": 0,
    }

    coll = [Foo("jazz", 11), Foo("mambo", 22)]
    assert Stream(coll).to_dict(lambda x: DictItem(x.name, x.num)) == {"jazz": 11, "mambo": 22}


def test_to_dict_merger(Foo):
    coll = [Foo("fizz", 1), Foo("fizz", 2), Foo("buzz", 2)]
    assert Stream(coll).to_dict(collector=lambda x: (x.name, x.num), merger=lambda old, new: old) == {
        "fizz": 1,
        "buzz": 2,
    }


def test_to_dict_duplicate_key_no_merger_raises(Foo):
    coll = [Foo("fizz", 1), Foo("fizz", 2), Foo("buzz", 2)]
    with pytest.raises(IllegalStateError) as e:
        Stream(coll).to_dict(
            collector=lambda x: (x.name, x.num),
        )
    assert str(e.value) == "Key 'fizz' already exists"


def test_to_dict_raises():
    with pytest.raises(UnsupportedTypeError, match="Cannot create dict items from 'int' type"):
        Stream.of(("x", 1), ("b", 2)).to_dict(lambda x: x[1])


def test_collect():
    assert Stream([1, 2, 3]).collect(tuple) == (1, 2, 3)
    assert Stream.of(1, 2, 3).collect(list) == [1, 2, 3]
    assert Stream.of(1, 1, 2, 2, 2, 3).collect(set) == {1, 2, 3}
    assert Stream.of(1, 2, 3, 4).collect(dict, lambda x: (str(x), x * 10)) == {
        "1": 10,
        "2": 20,
        "3": 30,
        "4": 40,
    }
    assert Stream([1, 2, 3, 4, 5]).collect(str) == "1, 2, 3, 4, 5"
    assert Stream([1, 2, 3, 4, 5]).collect(str, str_delimiter=" | ") == "1 | 2 | 3 | 4 | 5"
    assert Stream(["x", "y", "z"]).collect(str, str_delimiter="") == "xyz"


def test_to_dict_no_collector(Foo):
    first_dict = {"x": 1, "y": 2}
    second_dict = {"p": 33, "q": 44, "r": None}
    assert Stream(first_dict).concat(Stream(second_dict)).collect(dict) == {
        "x": 1,
        "y": 2,
        "p": 33,
        "q": 44,
        "r": None,
    }

    coll = [Foo("jazz", 11), Foo("mambo", 22)]
    assert Stream(coll).to_dict(lambda x: DictItem(x.name, x.num)) == {"jazz": 11, "mambo": 22}


def test_collect_to_dict_raises(Foo):
    coll = [Foo("fizz", 1), Foo("fizz", 2), Foo("buzz", 2)]
    with pytest.raises(UnsupportedTypeError) as e:
        Stream(coll).collect(dict)
    assert str(e.value) == "Cannot create dict items from 'Foo' type"

    with pytest.raises(UnsupportedTypeError) as e:
        Stream(coll).collect(dict, lambda x: "invalid")
    assert str(e.value) == "Cannot create dict items from 'str' type"


def test_collect_invalid_type(Foo):
    coll = [Foo("fizz", 1), Foo("fizz", 2), Foo("buzz", 2)]
    with pytest.raises(ValueError) as e:
        Stream(coll).collect(33)
    assert str(e.value) == "Invalid collection type"


def test_group_by():
    assert Stream("AAAABBBCCD").grouped_by() == {
        "A": ["A", "A", "A", "A"],
        "B": ["B", "B", "B"],
        "C": ["C", "C"],
        "D": ["D"],
    }


def test_group_by_custom_collector():
    assert Stream("AAAABBBCCD").grouped_by(collector=lambda k, g: (k, len(g))) == {
        "A": 4,
        "B": 3,
        "C": 2,
        "D": 1,
    }


def test_group_by_objects(Foo):
    coll = [
        Foo("fizz", 1),
        Foo("fizz", 2),
        Foo("fizz", 3),
        Foo("buzz", 2),
        Foo("buzz", 3),
        Foo("buzz", 4),
        Foo("buzz", 5),
    ]

    assert Stream(coll).grouped_by(
        classifier=lambda obj: obj.name,
        collector=lambda k, g: (k, [(obj.name, obj.num) for obj in list(g)]),
    ) == {
        "fizz": [("fizz", 1), ("fizz", 2), ("fizz", 3)],
        "buzz": [("buzz", 2), ("buzz", 3), ("buzz", 4), ("buzz", 5)],
    }


def test_group_by_empty():
    assert Stream.empty().grouped_by() == {}
    assert Stream([]).grouped_by(classifier=lambda x: x) == {}


def test_group_by_interleaved_keys():
    assert Stream("AbA").grouped_by() == {
        "A": ["A", "A"],
        "b": ["b"],
    }


def test_group_by_interleaved_keys_count_collector():
    assert Stream("AbA").grouped_by(collector=lambda k, g: (k, len(g))) == {
        "A": 2,
        "b": 1,
    }


def test_to_string(nested_json):
    assert Stream([1, (2, 3), {4, 5, 6}]).to_string() == "1, (2, 3), {4, 5, 6}"
    assert (
        Stream({"a": 1, "b": [2, 3]}).map(lambda x: {x.key: x.value}).to_string(delimiter=" | ")
        == "{'a': 1} | {'b': [2, 3]}"
    )
    assert Stream(["x", "y", "z"]).to_string(delimiter="") == "xyz"
    assert Stream(json.loads(nested_json)).collect(str) == Stream(json.loads(nested_json)).to_string()


def test_repr(nested_json):
    assert str(Stream.of(1, 2, 3)) == "Stream.of(1, 2, 3)"
    assert str(Stream([1, 2, 3])) == "Stream.of(1, 2, 3)"
    assert (
        str(Stream({"a": 1, "b": [2, 3], "c": {"x": "yz"}}))
        == "Stream.of(DictItem(key='a', value=1), DictItem(key='b', value=[2, 3]), DictItem(key='c', value=(DictItem(key='x', value='yz'),)))"
    )

    assert str(Stream(json.loads(nested_json))) == (
        "Stream.of("
        "DictItem(key='user', value=(DictItem(key='Name', value='John'), DictItem(key='Phone', value='555-123-4568'), DictItem(key='Security Number', value='3450678'))), "
        "DictItem(key='super_user', value=(DictItem(key='Name', value='sudo'), DictItem(key='Email', value='admin@sudo.su'), DictItem(key='Some Other Number', value='000-0011'))), "
        "DictItem(key='fraud', value=(DictItem(key='Name', value='Freud'), DictItem(key='Email', value='ziggy@psycho.au'))))"
    )


def test_repr_does_not_consume_stream(Flag):
    flag = Flag()
    stream = Stream.of(1, 2, 3).on_close(flag.flip)

    assert repr(stream) == "Stream.of(1, 2, 3)"
    assert stream._is_consumed is False
    assert flag.value is False
    assert stream.to_list() == [1, 2, 3]
    assert flag.value is True


def test_repr_truncates_long_stream():
    assert repr(Stream.of(0, 1, 2, 3, 4, 5)) == "Stream.of(0, 1, 2, 3, 4, ...)"


def test_repr_no_ellipsis_at_max_items():
    assert repr(Stream.of(0, 1, 2, 3, 4)) == "Stream.of(0, 1, 2, 3, 4)"


def test_repr_empty_stream():
    assert repr(Stream.empty()) == "Stream.of()"


def test_repr_unsized_iterable_falls_back_to_base():
    assert repr(Stream(i for i in range(3))) == "Stream.of(<iterable>)"


def test_repr_consumed_stream():
    stream = Stream([1, 2, 3])
    stream.close()
    assert repr(stream) == "Stream.of(<iterable>)"


def test_repr_truncation_does_not_consume_stream(Flag):
    flag = Flag()
    stream = Stream.of(*range(10)).on_close(flag.flip)

    assert repr(stream) == "Stream.of(0, 1, 2, 3, 4, ...)"
    assert stream._is_consumed is False
    assert flag.value is False
    assert stream.to_list() == list(range(10))
    assert flag.value is True


# ### nested streams ###
def test_nested_json_from_string(nested_json):
    assert (
        Stream(json.loads(nested_json))
        .filter(lambda outer: "user" in outer.key)
        .flat_map(
            lambda outer: (
                Stream(outer.value)
                .filter(lambda inner: len(inner.key) < 6)
                .map(lambda inner: inner.value)
                .to_list()
            )
        )
        .to_tuple()
    ) == ("John", "555-123-4568", "sudo", "admin@sudo.su")


def test_nested_json_querying_nested_dict_items(nested_json):
    assert (
        Stream(json.loads(nested_json))
        .flat_map(lambda x: x.value)
        .filter(lambda x: x.key == "Name" and "F" in x.value)
        .map(lambda x: x.value)
        .find_first()
        .get()
        == "Freud"
    )
