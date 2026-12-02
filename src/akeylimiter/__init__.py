import math
from collections.abc import Callable, Coroutine, MutableMapping
from functools import wraps
from inspect import iscoroutinefunction
from typing import Any, Concatenate, ParamSpec, TypeVar

from aiolimiter import AsyncLimiter
from cachetools.keys import hashkey, methodkey

P = ParamSpec("P")
R = TypeVar("R")


def _validate_rate(max_rate: float, time_period: float) -> None:
    if not math.isfinite(max_rate) or max_rate <= 0:
        raise ValueError("max_rate must be a finite positive number")

    if not math.isfinite(time_period) or time_period <= 0:
        raise ValueError("time_period must be a finite positive number")


def _get_limiter(
    store: MutableMapping[Any, Any],
    key: Any,
    max_rate: float,
    time_period: float,
) -> AsyncLimiter:
    try:
        return store[key]
    except KeyError:
        limiter = AsyncLimiter(max_rate, time_period)
        store[key] = limiter
        return limiter


def rate_limited(
    max_rate: float,
    time_period: float,
    store: MutableMapping[Any, Any],
    *,
    key: Callable[..., Any] = hashkey,
) -> Callable[
    [Callable[P, Coroutine[Any, Any, R]]],
    Callable[P, Coroutine[Any, Any, R]],
]:
    """Rate-limit an async function independently for each key."""
    _validate_rate(max_rate, time_period)

    def decorator(
        fn: Callable[P, Coroutine[Any, Any, R]],
    ) -> Callable[P, Coroutine[Any, Any, R]]:
        if not iscoroutinefunction(fn):
            raise TypeError(f"Expected coroutine function, got {fn!r}")

        @wraps(fn)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            limiter_key = key(*args, **kwargs)
            limiter = _get_limiter(store, limiter_key, max_rate, time_period)

            async with limiter:
                return await fn(*args, **kwargs)

        return wrapper

    return decorator


def rate_limited_method(
    max_rate: float,
    time_period: float,
    store_factory: Callable[[Any], MutableMapping[Any, Any]],
    *,
    key: Callable[..., Any] = methodkey,
) -> Callable[
    [Callable[Concatenate[Any, P], Coroutine[Any, Any, R]]],
    Callable[Concatenate[Any, P], Coroutine[Any, Any, R]],
]:
    """Rate-limit an async method independently for each instance and key."""
    _validate_rate(max_rate, time_period)

    def decorator(
        method: Callable[Concatenate[Any, P], Coroutine[Any, Any, R]],
    ) -> Callable[Concatenate[Any, P], Coroutine[Any, Any, R]]:
        if not iscoroutinefunction(method):
            raise TypeError(f"Expected coroutine function, got {method!r}")

        @wraps(method)
        async def wrapper(
            self: Any,
            *args: P.args,
            **kwargs: P.kwargs,
        ) -> R:
            store = store_factory(self)
            limiter_key = key(self, *args, **kwargs)
            limiter = _get_limiter(store, limiter_key, max_rate, time_period)

            async with limiter:
                return await method(self, *args, **kwargs)

        return wrapper

    return decorator
