import builtins
from collections import deque
from collections.abc import Mapping

from pyrio.decorators import handle_consumed, pre_call, raise_if_consumed, terminal
from pyrio.exceptions import IllegalStateError, NoneTypeError, UnsupportedTypeError
from pyrio.iterators import StreamGenerator
from pyrio.utils import DictItem, Optional

NEGATIVE_VALUE = "{name} cannot be negative"
INVALID_NON_NUMBER_ELEMENTS = "Cannot apply '{op}()' on non-number elements"


@pre_call(handle_consumed)
class BaseStream:
    """Base class for Stream objects; describes core supported operations"""

    def __init__(self, iterable):
        if iterable is None:
            raise NoneTypeError("Cannot create Stream from None")
        if isinstance(iterable, Mapping):
            iterable = tuple(DictItem(k, v) for k, v in iterable.items())
        self._iterable = iterable
        self._is_consumed = False
        self._on_close_handlers = []

    def __iter__(self):
        raise_if_consumed(self)

        def gen():
            try:
                yield from self.iterable
            finally:
                self.close()

        return gen()

    @property
    def iterable(self):
        raise_if_consumed(self)
        return self._iterable

    def concat(self, *streams):
        """Concatenates several streams together or adds new streams/collections to the current one"""
        self._iterable = StreamGenerator.concat(self._iterable, *streams)
        return self

    def prepend(self, iterable):
        """Prepends iterable to current stream"""
        self._iterable = StreamGenerator.concat(iterable, self._iterable)
        return self

    def filter(self, predicate):
        """Filters values in stream based on given predicate function"""
        self._iterable = StreamGenerator.filter(self._iterable, predicate)
        return self

    def map(self, mapper):
        """Returns a stream consisting of the results of applying the given function to the elements of this stream"""
        self._iterable = StreamGenerator.map(self._iterable, mapper)
        return self

    def filter_map(self, mapper, *, discard_falsy=False):
        """Filters out all None or falsy values and applies mapper function to the elements of the stream"""
        self._iterable = StreamGenerator.filter_map(self._iterable, mapper, discard_falsy)
        return self

    def flat_map(self, mapper):
        """Maps each element of the stream and yields the elements of the produced iterators"""
        self._iterable = StreamGenerator.flat_map(self._iterable, mapper)
        return self

    def flatten(self, max_depth=None):
        """Converts a Stream of multidimensional collection into a one-dimensional, or removes up to max_depth levels"""
        if max_depth is not None and max_depth < 0:
            raise ValueError(NEGATIVE_VALUE.format(name="Flatten depth"))
        self._iterable = StreamGenerator.flatten(self._iterable, max_depth)
        return self

    def peek(self, operation):
        """Performs the provided operation on each element of the stream without consuming it"""
        self._iterable = StreamGenerator.peek(self._iterable, operation)
        return self

    def distinct(self, selector=None):
        """Returns a stream with the distinct elements of the current one.
        If a selector is passed the distinction is based on the selected item property"""
        self._iterable = StreamGenerator.distinct(self._iterable, selector)
        return self

    @terminal
    def len(self):
        """Returns the count of elements in the stream"""
        try:
            return len(self._iterable)
        except TypeError:
            # len(tuple(self._iterable)) is 2x faster but costs O(n) extra memory
            return sum(1 for _ in self._iterable)

    @terminal
    def sum(self):
        """Sums the elements of the stream"""
        try:
            return sum(self._iterable)
        except TypeError as e:
            raise ValueError(INVALID_NON_NUMBER_ELEMENTS.format(op=self.sum.__name__)) from e

    @terminal
    def average(self):
        """Returns Optional with the average value of elements in the stream"""
        total = 0
        count = 0
        try:
            for i in self._iterable:
                total += i
                count += 1
        except TypeError as e:
            raise ValueError(INVALID_NON_NUMBER_ELEMENTS.format(op=self.average.__name__)) from e

        if count == 0:
            return Optional.empty()
        return Optional.of(total / count)

    def skip(self, count):
        """Discards the first n elements of the stream and returns a new stream with the remaining ones"""
        if count < 0:
            raise ValueError(NEGATIVE_VALUE.format(name="Skip count"))
        self._iterable = StreamGenerator.skip(self._iterable, count)
        return self

    def limit(self, count):
        """Returns a stream with the first n elements, or fewer if the underlying iterator ends sooner"""
        if count < 0:
            raise ValueError(NEGATIVE_VALUE.format(name="Limit count"))
        self._iterable = StreamGenerator.limit(self._iterable, count)
        return self

    def head(self, count):
        """Alias for 'limit'"""
        if count < 0:
            raise ValueError(NEGATIVE_VALUE.format(name="Head count"))
        self._iterable = StreamGenerator.limit(self._iterable, count)
        return self

    def tail(self, count):
        """Returns a stream with the last n elements, or fewer if the underlying iterator ends sooner"""
        if count < 0:
            raise ValueError(NEGATIVE_VALUE.format(name="Tail count"))
        self._iterable = StreamGenerator.tail(self._iterable, count)
        return self

    def take_while(self, predicate):
        """Returns a stream that yields elements based on a predicate"""
        self._iterable = StreamGenerator.take_while(self._iterable, predicate)
        return self

    def drop_while(self, predicate):
        """Returns a stream that skips elements based on a predicate and yields the remaining ones"""
        self._iterable = StreamGenerator.drop_while(self._iterable, predicate)
        return self

    @terminal
    def take_first(self, default=None):
        """Returns Optional with the first element of the stream or a default value"""
        return Optional.of_nullable(next(iter(self._iterable), default))

    @terminal
    def take_last(self, default=None):
        """Returns Optional with the last element of the stream or a default value"""
        last_item = deque(self._iterable, maxlen=1)
        return Optional.of_nullable(last_item[0] if last_item else default)

    def sort(self, comparator=None, *, reverse=False):
        """
        Sorts the elements of the current stream according to natural order or based on the given comparator.
        If 'reverse' flag is True, the elements are sorted in descending order
        """
        self._iterable = StreamGenerator.sort(self._iterable, comparator, reverse)
        return self

    def reverse(self, comparator=None):
        """
        Sorts the elements of the current stream in descending order.
        Alias for 'sort(comparator, reverse=True)'
        """
        self._iterable = StreamGenerator.sort(self._iterable, comparator, reverse=True)
        return self

    @terminal
    def find_first(self, predicate=None):
        """
        Searches for an element of the stream that satisfies a predicate.
        (Without a predicate this matches `take_first()`)
        Returns an Optional with the first found value, if any, or None
        """
        if predicate is None:
            return Optional.of_nullable(next(iter(self._iterable), None))
        return Optional.of_nullable(next(filter(predicate, self._iterable), None))

    @terminal
    def any_match(self, predicate):
        """Returns whether any elements of the stream match the given predicate"""
        return any(predicate(i) for i in self._iterable)

    @terminal
    def all_match(self, predicate):
        """Returns whether all elements of the stream match the given predicate"""
        return all(predicate(i) for i in self._iterable)

    @terminal
    def none_match(self, predicate):
        """Returns whether no elements of the stream match the given predicate"""
        return not any(predicate(i) for i in self._iterable)

    @terminal
    def min(self, comparator=None, default=None):
        """Returns Optional with the minimum element of the stream according to the given comparator"""
        return Optional.of_nullable(min(self._iterable, key=comparator, default=default))

    @terminal
    def max(self, comparator=None, default=None):
        """Returns Optional with the maximum element of the stream according to the given comparator"""
        return Optional.of_nullable(max(self._iterable, key=comparator, default=default))

    @terminal
    def for_each(self, operation):
        """Performs an action for each element of this stream"""
        for i in self._iterable:
            operation(i)

    def enumerate(self, start=0):
        """
        Returns each element of the Stream preceded by his corresponding index
        (by default starting from 0 if not specified otherwise)
        """
        self._iterable = StreamGenerator.enumerate(self._iterable, start)
        return self

    @terminal
    def reduce(self, accumulator, identity=None):
        """
        Reduces the elements to a single one, by repeatedly applying a reducing operation.
        Returns Optional with the result, if any, or None
        """
        curr_iter = iter(self._iterable)
        try:
            if identity is None:
                identity = next(curr_iter)
        except StopIteration:
            return Optional.of_nullable(identity)

        for i in curr_iter:
            identity = accumulator(identity, i)
        return Optional.of_nullable(identity)

    @terminal
    def compare_with(self, other, comparator=None):
        """Compares current stream with another one based on a given comparator"""
        comparator = comparator or (lambda a, b: a == b)
        left = iter(self._iterable)
        right = iter(other)
        sentinel = object()
        while True:
            a = next(left, sentinel)
            b = next(right, sentinel)
            if a is sentinel and b is sentinel:
                return True
            if a is sentinel or b is sentinel:
                return False
            if not comparator(a, b):
                return False

    # ### collectors ###
    @terminal
    def collect(self, collection_type, dict_collector=None, dict_merger=None, str_delimiter=", "):
        """
        Returns a collection from the stream.

        In case of dict:
        The 'dict_collector' function receives an element from the stream and returns a (key, value) pair or a DictItem
        specifying how the dict should be constructed.

        The 'dict_merger' functions indicates in the case of a collision (duplicate keys), which entry should be kept.
        E.g. lambda old, new: new

        In case of str:
        Concatenates the elements of the Stream, separated by the specified 'str_delimiter'
        """
        match collection_type:
            case builtins.tuple:
                return self.to_tuple()
            case builtins.list:
                return self.to_list()
            case builtins.set:
                return self.to_set()
            case builtins.dict:
                return self.to_dict(dict_collector, dict_merger)
            case builtins.str:
                return self.to_string(str_delimiter)
            case _:
                raise ValueError("Invalid collection type")

    @terminal
    def to_list(self):
        """Returns a list of the elements of the current stream"""
        return list(self._iterable)

    @terminal
    def to_tuple(self):
        """Returns a tuple of the elements of the current stream"""
        return tuple(self._iterable)

    @terminal
    def to_set(self):
        """Returns a set of the elements of the current stream"""
        return set(self._iterable)

    @terminal
    def to_dict(self, collector=None, merger=None):
        """
        Returns a dict of the elements of the current stream.

        The 'collector' function receives an element from the stream and returns a (key, value) pair or a DictItem
        specifying how the dict should be constructed.

        The 'merger' functions indicates in the case of a collision (duplicate keys), which entry should be kept.
        E.g. lambda old, new: new
        """
        result = {}
        source = (collector(i) for i in self._iterable) if collector else self._iterable
        for item in source:
            k, v = self._unpack_dict_item(item)
            if k in result:
                if merger is None:
                    raise IllegalStateError(f"Key '{k}' already exists")
                v = merger(result[k], v)
            result[k] = v
        return result

    def _unpack_dict_item(self, item):  # noqa
        match item:
            case tuple():
                return item[0], item[1]
            case DictItem():
                # let's not make unnecessary calls to property getters
                return item._key, item._value  # noqa
            case _:
                raise UnsupportedTypeError(f"Cannot create dict items from '{item.__class__.__name__}' type")

    @terminal
    def to_string(self, delimiter=", "):
        """Concatenates the elements of the Stream, separated by the specified delimiter"""
        return delimiter.join(str(i) for i in self._iterable)

    @terminal
    def grouped_by(self, classifier=None, collector=None):
        """
        Performs a "group by" operation on the elements of the stream according to a classification function.
        Returns the results in a dict built using collector function
        (optionally provided by the user or via a default one)
        """
        classifier = (lambda x: x) if classifier is None else classifier
        buckets = {}
        for item in self._iterable:
            key = classifier(item)
            buckets.setdefault(key, []).append(item)

        if collector is None:
            return buckets

        return dict(collector(k, v) for k, v in buckets.items())

    @terminal
    def quantify(self, predicate=bool):
        """Count how many of the elements are Truthy or evaluate to True based on a given predicate"""
        return sum(self.map(predicate))

    def on_close(self, handler):
        """Returns an equivalent stream with additional close handlers"""
        if not callable(handler):
            # since handler is called after stream result is materialized - check early on to avoid expensive computation
            raise TypeError(f"'{handler}' is not callable")
        self._on_close_handlers.append(handler)
        return self

    def close(self):
        """Closes the stream, causing the provided close handlers to be called LIFO"""
        if self._is_consumed:
            return

        errors = []
        while self._on_close_handlers:
            handler = self._on_close_handlers.pop()
            try:
                handler()
            except Exception as e:
                errors.append(e)
        self._is_consumed = True

        if len(errors) == 1:
            raise errors[0]
        if len(errors) > 1:
            raise ExceptionGroup("on_close handlers failed", errors)

    # ### let's look nice ###
    def __repr__(self):
        return f"{self.__class__.__name__}.of(<iterable>)"
