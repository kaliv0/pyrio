import itertools as it
import operator
from collections import deque
from collections.abc import Sequence
from functools import wraps
from inspect import signature

from pyrio.decorators import handle_consumed, map_dict_items, pre_call, raise_if_consumed, terminal
from pyrio.exceptions import MethodNotFoundError
from pyrio.utils import Optional

INVALID_SIZE = "{name} size must be at least {n}"


@pre_call(handle_consumed)
class ItertoolsMixin:
    """Provides integration with itertools methods. Pass corresponding parameters as kwargs"""

    iterable = None

    def __getattr__(self, item):
        # NB: pre_call skips __gettattr__ -> whitout this check consumed stream can still try to call dynamic itertools
        raise_if_consumed(self)

        func = getattr(it, item, None)
        if func is None:
            raise MethodNotFoundError(f"'{item}' not found")

        @wraps(func)
        def wrapper(**kwargs):
            return self._integrate(func, **kwargs)

        return wrapper

    def _integrate(self, it_func, **kwargs):
        # itetools API's are a complete mess - let's try to tackle it here
        match it_func.__name__:
            case "islice":
                args = [kwargs.pop(name, None) for name in ("start", "stop", "step")]
                # islice rejects any other names left in kwargs
                self.iterable = it_func(self.iterable, *args, **kwargs)
            case "chain":
                self.iterable = map_dict_items(it_func)(self.iterable, *kwargs.values())
            case "repeat" | "tee":
                self.iterable = it_func(self.iterable, *kwargs.values())
            case "dropwhile" | "filterfalse" | "starmap" | "takewhile":
                self.iterable = it_func(*kwargs.values(), self.iterable)
            case "product" | "zip_longest":
                self.iterable = it_func(*self.iterable, **kwargs)
            case _:
                try:
                    parameters = signature(it_func).parameters
                except ValueError:
                    parameters = {}

                # only iterable as arg
                if len(parameters) == 1 and "iterable" in parameters:
                    # NB: pass extra unnecessary **kwargs so we raise proper Exception
                    self.iterable = it_func(self.iterable, **kwargs)
                # all kwargs
                else:
                    if sequence := next((name for name in {"iterable", "data"} if name in parameters), None):
                        kwargs[sequence] = self.iterable
                    self.iterable = it_func(**kwargs)

        return self

    # ### 'recipes' ###
    # https://docs.python.org/3/library/itertools.html#itertools-recipes
    def tabulate(self, mapper, start=0):
        """Returns function(0), function(1), ..."""
        self.iterable = map(mapper, it.count(start))
        return self

    def repeat_func(self, operation, times=None):
        """Repeats calls to func with specified arguments"""
        args = tuple(self.iterable)
        self.iterable = it.starmap(operation, it.repeat(args) if times is None else it.repeat(args, times))
        return self

    def ncycles(self, count=0):
        """Returns the stream elements n times"""
        self.iterable = it.chain.from_iterable(it.repeat(tuple(self.iterable), count))
        return self

    def advance(self, n=None):
        """Advances the iterator n-steps ahead. If n is None, drains stream entirely without closing it"""
        if n is None:
            self.iterable = deque(self.iterable, maxlen=0)
            return self
        if n < 0:
            raise ValueError("Advance boundary cannot be negative")
        self.iterable = it.islice(self.iterable, n, None)
        return self

    @terminal
    def all_equal(self, key=None):
        """Returns True if all elements of the stream are equal to each other"""
        return len(list(it.islice(it.groupby(self.iterable, key), 2))) <= 1

    @terminal
    def take_nth(self, idx, default=None):
        """Returns Optional with the nth element of the stream or a default value"""
        if idx < 0:
            self._ensure_sized()
            if (idx := len(self.iterable) + idx) < 0:
                return Optional.of_nullable(default)
        return Optional.of_nullable(next(it.islice(self.iterable, idx, None), default))

    def view(self, start=0, stop=None, step=None):
        """Provides access to a selected part of the stream"""
        if step is not None and step < 0:
            raise ValueError("Step must be a positive integer or None")

        negative_start = start < 0
        negative_stop = stop is not None and stop < 0
        if negative_start or negative_stop:
            self._ensure_sized()
            length = len(self.iterable)
            if negative_start:
                start = max(length + start, 0)
            if negative_stop:
                stop = max(length + stop, 0)

        self.iterable = it.islice(self.iterable, start, stop, step)
        return self

    def _ensure_sized(self):
        try:
            len(self.iterable)
        except TypeError:
            self.iterable = list(self.iterable)
        return self

    # ### unique ###
    def unique(self, key=None, reverse=False):
        """Yields unique elements in sorted order. Supports unhashable inputs"""
        self.iterable = self._unique(sorted(self.iterable, key=key, reverse=reverse), key=key)
        return self

    @staticmethod
    def _unique(iterable, key=None):
        return map(next, map(operator.itemgetter(1), it.groupby(iterable, key)))

    def unique_just_seen(self, key=None):
        """Yields unique elements, preserving order. Remembers only the element just seen"""
        self.iterable = map(next, map(operator.itemgetter(1), it.groupby(self.iterable, key)))
        return self

    def unique_ever_seen(self, key=None):
        """Yields unique elements, preserving order. Remembers all elements ever seen"""
        self.iterable = self._unique_ever_seen(self.iterable, key)
        return self

    @staticmethod
    def _unique_ever_seen(iterable, key=None):
        seen = set()
        for element in iterable:
            k = key(element) if key else element
            if k not in seen:
                seen.add(k)
                yield element

    # ### ###
    def sliding_window(self, n):
        """Collects data into overlapping fixed-length chunks or blocks"""
        if n < 1:
            raise ValueError(INVALID_SIZE.format(name="Window", n=1))
        self.iterable = self._sliding_window(self.iterable, n)
        return self

    @staticmethod
    def _sliding_window(iterable, n):
        iterator = iter(iterable)
        window = deque(it.islice(iterator, n - 1), maxlen=n)
        for x in iterator:
            window.append(x)
            yield tuple(window)

    def grouper(self, n, *, incomplete="fill", fill_value=None):
        """Collects data into non-overlapping fixed-length chunks or blocks"""
        if n < 1:
            raise ValueError(INVALID_SIZE.format(name="Group", n=1))
        self.iterable = self._grouper(n, incomplete, fill_value)
        return self

    def _grouper(self, n, incomplete="fill", fill_value=None):
        iterators = [iter(self.iterable)] * n
        match incomplete:
            case "fill":
                return it.zip_longest(*iterators, fillvalue=fill_value)
            case "strict":
                return zip(*iterators, strict=True)
            case "ignore":
                return zip(*iterators)
            case _:
                raise ValueError(
                    f"Invalid incomplete flag '{incomplete}', expected: 'fill', 'strict', or 'ignore'"
                )

    def round_robin(self):
        """Visits input iterables in a cycle until each is exhausted"""
        self._ensure_sized()
        self.iterable = self._round_robin(self.iterable)
        return self

    @staticmethod
    def _round_robin(iterable):
        # Algorithm credited to George Sakkis
        iterators = map(iter, iterable)
        for num_active in range(len(iterable), 0, -1):
            iterators = it.cycle(it.islice(iterators, num_active))
            yield from map(next, iterators)

    def partition(self, predicate):
        """
        Partitions entries into true and false entries.
        Returns a stream of two nested generators
        """
        true_iter, false_iter = it.tee(self.iterable)
        self.iterable = filter(predicate, true_iter), it.filterfalse(predicate, false_iter)
        return self

    def subslices(self):
        """Returns all contiguous non-empty sub-slices"""
        if not isinstance(self.iterable, Sequence) or isinstance(self.iterable, deque):
            # deque is a Sequence, but cannot be sliced
            self.iterable = list(self.iterable)
        slices = it.starmap(slice, it.combinations(range(len(self.iterable) + 1), 2))
        self.iterable = map(operator.getitem, it.repeat(self.iterable), slices)  # noqa
        return self

    def find_indices(self, value, start=0, stop=None):
        """Returns indices where a value occurs in a sequence or iterable"""
        self.iterable = (
            idx
            for idx, element in enumerate(it.islice(self.iterable, start, stop), start)
            if element is value or element == value
        )
        return self
