from functools import wraps
from types import FunctionType

from pyrio.exceptions import IllegalStateError


def pre_call(function_decorator):
    """Wrap public instance methods."""

    def decorator(cls):
        for name, obj in vars(cls).items():
            # skip privates & dunders
            if name.startswith("_") or name == "close":
                continue
            # apply only on instance methods
            if isinstance(obj, FunctionType):
                setattr(cls, name, function_decorator(obj))
        return cls

    return decorator


def handle_consumed(func):
    """Block ops on consumed streams, auto-close after @terminal methods."""
    should_close = is_terminal(func)

    @wraps(func)
    def wrapper(self, *args, **kwargs):
        raise_if_consumed(self)
        try:
            return func(self, *args, **kwargs)
        finally:
            if should_close:
                self.close()

    return wrapper


def terminal(func):
    """Marks a stream method as terminal."""
    func._terminal = True
    return func


def is_terminal(func):
    return getattr(func, "_terminal", False)


def raise_if_consumed(obj):
    # __dict__ avoids __getattr__ (no recursion if flag missing mid-init)
    if obj.__dict__.get("_is_consumed", False):
        raise IllegalStateError("Stream object already consumed")
