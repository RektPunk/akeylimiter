import asyncio
from typing import Any

import pytest
from aiolimiter import AsyncLimiter
from cachetools import TTLCache

from akeylimiter import rate_limited, rate_limited_method


@pytest.fixture
def service_class():
    class Service:
        def __init__(self) -> None:
            self.limiters = {}

        @rate_limited_method(
            max_rate=10,
            time_period=1,
            store_factory=lambda self: self.limiters,
        )
        async def generate(self, key: str) -> str:
            """Generate a value."""
            return key

    return Service


class TestRateLimited:
    async def test_calls(self):
        store = {}

        @rate_limited(10, 1, store)
        async def fetch(value: str) -> str:
            return value

        assert await fetch("hello") == "hello"

    async def test_reuses_limiter(self):
        store = {}

        @rate_limited(10, 1, store)
        async def fetch(key: str) -> str:
            return key

        await fetch("key-1")
        limiter = store[("key-1",)]

        await fetch("key-1")

        assert len(store) == 1
        assert store[("key-1",)] is limiter

    async def test_separates_keys(self):
        store = {}

        @rate_limited(10, 1, store)
        async def fetch(key: str) -> str:
            return key

        await fetch("key-1")
        await fetch("key-2")

        assert len(store) == 2
        assert store[("key-1",)] is not store[("key-2",)]

    async def test_custom_key(self):
        store = {}

        @rate_limited(
            10,
            1,
            store,
            key=lambda user_id, value: user_id,
        )
        async def fetch(user_id: str, value: str) -> str:
            return value

        await fetch("user-1", "hello")
        await fetch("user-1", "world")
        await fetch("user-2", "hello")

        assert len(store) == 2
        assert "user-1" in store
        assert "user-2" in store

    async def test_custom_key_kwargs(self):
        store = {}

        @rate_limited(
            10,
            1,
            store,
            key=lambda key, **_: key,
        )
        async def fetch(key: str, *, value: str) -> str:
            return value

        await fetch("key-1", value="hello")
        await fetch("key-1", value="world")

        assert len(store) == 1
        assert "key-1" in store

    async def test_custom_store(self):
        store = TTLCache(maxsize=100, ttl=60)

        @rate_limited(
            10,
            1,
            store,
            key=lambda key: key,
        )
        async def fetch(key: str) -> str:
            return key

        await fetch("key-1")

        assert "key-1" in store
        assert isinstance(store["key-1"], AsyncLimiter)

    async def test_metadata(self):
        store = {}

        @rate_limited(10, 1, store)
        async def fetch(value: str) -> str:
            """Fetch a value."""
            return value

        assert fetch.__name__ == "fetch"
        assert fetch.__doc__ == "Fetch a value."

    @pytest.mark.parametrize(
        ("max_rate", "time_period"),
        [
            (0, 1),
            (-1, 1),
            (float("nan"), 1),
            (float("inf"), 1),
            (10, 0),
            (10, -1),
            (10, float("nan")),
            (10, float("inf")),
        ],
    )
    def test_invalid_rate(self, max_rate, time_period):
        with pytest.raises(ValueError):
            rate_limited(max_rate, time_period, {})

    def test_sync_function(self):
        decorator = rate_limited(10, 1, {})

        def fetch() -> int:
            return 1

        with pytest.raises(
            TypeError,
            match="Expected coroutine function",
        ):
            decorator(fetch)  # type: ignore[arg-type]

    async def test_rate_limits(self):
        store = {}

        @rate_limited(2, 1, store)
        async def fetch(key: str) -> str:
            return key

        await fetch("key-1")
        await fetch("key-1")

        start = asyncio.get_running_loop().time()
        await fetch("key-1")
        elapsed = asyncio.get_running_loop().time() - start

        assert elapsed >= 0.45

    async def test_separate_limits(self):
        store = {}

        @rate_limited(1, 1, store)
        async def fetch(key: str) -> str:
            return key

        await fetch("key-1")

        start = asyncio.get_running_loop().time()
        await fetch("key-2")
        elapsed = asyncio.get_running_loop().time() - start

        assert elapsed < 0.5

    async def test_concurrent_calls(self):
        store = {}

        @rate_limited(1, 1, store)
        async def fetch(key: str) -> str:
            return key

        start = asyncio.get_running_loop().time()

        results = await asyncio.gather(
            fetch("key-1"),
            fetch("key-1"),
        )

        elapsed = asyncio.get_running_loop().time() - start

        assert results == ["key-1", "key-1"]
        assert elapsed >= 0.9

    async def test_concurrent_different_keys(self):
        store = {}

        @rate_limited(1, 1, store)
        async def fetch(key: str) -> str:
            return key

        start = asyncio.get_running_loop().time()

        results = await asyncio.gather(
            fetch("key-1"),
            fetch("key-2"),
        )

        elapsed = asyncio.get_running_loop().time() - start

        assert results == ["key-1", "key-2"]
        assert elapsed < 0.5

    async def test_exception(self):
        store = {}

        @rate_limited(10, 1, store)
        async def fetch(key: str) -> str:
            raise RuntimeError("request failed")

        with pytest.raises(RuntimeError, match="request failed"):
            await fetch("key-1")

        assert ("key-1",) in store

    async def test_limiter_applies_after_exception(self):
        store = {}

        @rate_limited(
            max_rate=1,
            time_period=1,
            store=store,
            key=lambda key, **_: key,
        )
        async def fetch(key: str, fail: bool = False) -> str:
            if fail:
                raise RuntimeError("request failed")
            return key

        with pytest.raises(RuntimeError, match="request failed"):
            await fetch("key-1", fail=True)

        start = asyncio.get_running_loop().time()
        result = await fetch("key-1")
        elapsed = asyncio.get_running_loop().time() - start

        assert result == "key-1"
        assert elapsed >= 0.9


class TestRateLimitedMethod:
    async def test_calls(self, service_class):
        service = service_class()

        assert await service.generate("key-1") == "key-1"

    async def test_reuses_limiter(self, service_class):
        service = service_class()

        await service.generate("key-1")
        limiter = service.limiters[("key-1",)]

        await service.generate("key-1")

        assert len(service.limiters) == 1
        assert service.limiters[("key-1",)] is limiter

    async def test_separates_keys(self, service_class):
        service = service_class()

        await service.generate("key-1")
        await service.generate("key-2")

        assert len(service.limiters) == 2
        assert ("key-1",) in service.limiters
        assert ("key-2",) in service.limiters

        assert service.limiters[("key-1",)] is not service.limiters[("key-2",)]

    async def test_separates_instances(self, service_class):
        service1 = service_class()
        service2 = service_class()

        await service1.generate("key-1")
        await service2.generate("key-1")

        assert service1.limiters[("key-1",)] is not service2.limiters[("key-1",)]

    async def test_custom_key(self):
        class Service:
            def __init__(self) -> None:
                self.limiters = {}

            @rate_limited_method(
                10,
                1,
                store_factory=lambda self: self.limiters,
                key=lambda self, key, value: key,
            )
            async def generate(self, key: str, value: str) -> str:
                return value

        service = Service()

        await service.generate("key-1", "hello")
        await service.generate("key-1", "world")
        await service.generate("key-2", "hello")

        assert len(service.limiters) == 2
        assert "key-1" in service.limiters
        assert "key-2" in service.limiters

    async def test_custom_key_kwargs(self):
        class Service:
            def __init__(self) -> None:
                self.limiters = {}

            @rate_limited_method(
                10,
                1,
                store_factory=lambda self: self.limiters,
                key=lambda self, key, **_: key,
            )
            async def generate(
                self,
                key: str,
                *,
                value: str,
            ) -> str:
                return value

        service = Service()

        await service.generate("key-1", value="hello")
        await service.generate("key-1", value="world")

        assert len(service.limiters) == 1
        assert "key-1" in service.limiters

    async def test_metadata(self, service_class):
        assert service_class.generate.__name__ == "generate"
        assert service_class.generate.__doc__ == "Generate a value."

    @pytest.mark.parametrize(
        ("max_rate", "time_period"),
        [
            (0, 1),
            (-1, 1),
            (float("nan"), 1),
            (float("inf"), 1),
            (10, 0),
            (10, -1),
            (10, float("nan")),
            (10, float("inf")),
        ],
    )
    def test_invalid_rate(self, max_rate, time_period):
        with pytest.raises(ValueError):
            rate_limited_method(
                max_rate,
                time_period,
                store_factory=lambda self: {},
            )

    def test_sync_method(self):
        def generate(self: Any, key: str) -> int:
            return 1

        decorator = rate_limited_method(
            10,
            1,
            store_factory=lambda self: {},
        )

        with pytest.raises(
            TypeError,
            match="Expected coroutine function",
        ):
            decorator(generate)  # type: ignore[arg-type]

    async def test_rate_limits(self):
        class Service:
            def __init__(self) -> None:
                self.limiters = {}

            @rate_limited_method(
                2,
                1,
                store_factory=lambda self: self.limiters,
            )
            async def generate(self, key: str) -> str:
                return key

        service = Service()

        await service.generate("key-1")
        await service.generate("key-1")

        start = asyncio.get_running_loop().time()
        await service.generate("key-1")
        elapsed = asyncio.get_running_loop().time() - start

        assert elapsed >= 0.45

    async def test_separate_limits(self):
        service = self._create_limited_service()

        await service.generate("key-1")

        start = asyncio.get_running_loop().time()
        await service.generate("key-2")
        elapsed = asyncio.get_running_loop().time() - start

        assert elapsed < 0.5

    async def test_concurrent_calls(self):
        service = self._create_limited_service()

        start = asyncio.get_running_loop().time()

        results = await asyncio.gather(
            service.generate("key-1"),
            service.generate("key-1"),
        )

        elapsed = asyncio.get_running_loop().time() - start

        assert results == ["key-1", "key-1"]
        assert elapsed >= 0.9

    async def test_concurrent_different_keys(self):
        service = self._create_limited_service()

        start = asyncio.get_running_loop().time()

        results = await asyncio.gather(
            service.generate("key-1"),
            service.generate("key-2"),
        )

        elapsed = asyncio.get_running_loop().time() - start

        assert results == ["key-1", "key-2"]
        assert elapsed < 0.5

    async def test_exception(self):
        class Service:
            def __init__(self) -> None:
                self.limiters = {}

            @rate_limited_method(
                10,
                1,
                store_factory=lambda self: self.limiters,
            )
            async def generate(self, key: str) -> str:
                raise RuntimeError("generation failed")

        service = Service()

        with pytest.raises(
            RuntimeError,
            match="generation failed",
        ):
            await service.generate("key-1")

        assert ("key-1",) in service.limiters

    @staticmethod
    def _create_limited_service():
        class Service:
            def __init__(self) -> None:
                self.limiters = {}

            @rate_limited_method(
                1,
                1,
                store_factory=lambda self: self.limiters,
            )
            async def generate(self, key: str) -> str:
                return key

        return Service()
