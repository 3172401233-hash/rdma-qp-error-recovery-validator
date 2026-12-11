"""Bounded containers with both entry-count and estimated-byte ceilings."""

from __future__ import annotations

import sys
from collections import deque
from collections.abc import Callable, Iterable
from typing import Generic, TypeVar

K = TypeVar("K")
V = TypeVar("V")
T = TypeVar("T")


class LimitExceeded(RuntimeError):
    def __init__(
        self,
        name: str,
        projected_entries: int,
        max_entries: int,
        projected_bytes: int,
        max_bytes: int,
    ) -> None:
        super().__init__(
            f"{name} limit exceeded: entries {projected_entries}/{max_entries}, "
            f"bytes {projected_bytes}/{max_bytes}"
        )
        self.name = name
        self.projected_entries = projected_entries
        self.max_entries = max_entries
        self.projected_bytes = projected_bytes
        self.max_bytes = max_bytes


def estimate_size(value: object, seen: set[int] | None = None) -> int:
    """Estimate the in-process memory occupied by a domain object."""

    if seen is None:
        seen = set()
    marker = id(value)
    if marker in seen:
        return 0
    seen.add(marker)

    if isinstance(value, (str, bytes, bytearray, memoryview)):
        return sys.getsizeof(value)
    if isinstance(value, dict):
        total = sys.getsizeof(value)
        for key, item in value.items():
            total += estimate_size(key, seen) + estimate_size(item, seen)
        return total
    if isinstance(value, (list, tuple, set, frozenset, deque)):
        total = sys.getsizeof(value)
        for item in value:
            total += estimate_size(item, seen)
        return total
    fields = getattr(type(value), "__dataclass_fields__", None)
    if fields:
        total = sys.getsizeof(value)
        for field_name in fields:
            total += estimate_size(getattr(value, field_name), seen)
        return total
    return sys.getsizeof(value)


class BoundedRegistry(Generic[K, V]):
    """Dictionary table whose active records are never evicted silently."""

    def __init__(
        self,
        name: str,
        max_entries: int,
        max_bytes: int,
        size_fn: Callable[[V], int] | None = None,
    ) -> None:
        if max_entries <= 0 or max_bytes <= 0:
            raise ValueError("bounded registry caps must be positive")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._size_fn = size_fn
        self._values: dict[K, V] = {}
        self._sizes: dict[K, int] = {}
        self._bytes = 0
        self.peak_entries = 0
        self.peak_bytes = 0
        self.rejected_puts = 0

    def item_size(self, key: K, value: V, size: int | None = None) -> int:
        if size is not None:
            return max(0, size)
        if self._size_fn is not None:
            return max(0, self._size_fn(value))
        return estimate_size(value) + len(str(key).encode("utf-8"))

    def add(
        self,
        key: K,
        value: V,
        size: int | None = None,
        *,
        replace: bool = False,
    ) -> V:
        item_size = self.item_size(key, value, size)
        if key in self._values:
            if not replace:
                raise KeyError(f"{self.name} already contains {key!r}")
            self.discard(key)

        projected_entries = len(self._values) + 1
        projected_bytes = self._bytes + item_size
        if projected_entries > self.max_entries or projected_bytes > self.max_bytes:
            self.rejected_puts += 1
            raise LimitExceeded(
                self.name,
                projected_entries,
                self.max_entries,
                projected_bytes,
                self.max_bytes,
            )

        self._values[key] = value
        self._sizes[key] = item_size
        self._bytes += item_size
        self.peak_entries = max(self.peak_entries, len(self._values))
        self.peak_bytes = max(self.peak_bytes, self._bytes)
        return value

    def discard(self, key: K) -> None:
        size = self._sizes.pop(key, 0)
        self._values.pop(key, None)
        self._bytes = max(0, self._bytes - size)

    def pop(self, key: K) -> V:
        value = self._values[key]
        self.discard(key)
        return value

    def get(self, key: K, default: V | None = None) -> V | None:
        return self._values.get(key, default)

    def require(self, key: K) -> V:
        try:
            return self._values[key]
        except KeyError as exc:
            raise KeyError(f"{self.name} missing {key!r}") from exc

    def keys(self) -> Iterable[K]:
        return self._values.keys()

    def values(self) -> Iterable[V]:
        return self._values.values()

    def items(self) -> Iterable[tuple[K, V]]:
        return self._values.items()

    def __contains__(self, key: object) -> bool:
        return key in self._values

    def __len__(self) -> int:
        return len(self._values)

    @property
    def bytes_used(self) -> int:
        return self._bytes

    def snapshot(self) -> dict[str, object]:
        return {
            "name": self.name,
            "entries": len(self._values),
            "max_entries": self.max_entries,
            "bytes": self._bytes,
            "max_bytes": self.max_bytes,
            "peak_entries": self.peak_entries,
            "peak_bytes": self.peak_bytes,
            "rejected_puts": self.rejected_puts,
            "within_budget": (
                len(self._values) <= self.max_entries
                and self._bytes <= self.max_bytes
            ),
        }


class BoundedRing(Generic[T]):
    """FIFO ring used for audit, quarantine and deduplication evidence."""

    def __init__(
        self,
        name: str,
        max_entries: int,
        max_bytes: int | None = None,
        size_fn: Callable[[T], int] | None = None,
    ) -> None:
        if max_entries <= 0:
            raise ValueError("ring max entries must be positive")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes if max_bytes is not None else 1024 * 1024 * 1024
        self._size_fn = size_fn
        self._items: deque[T] = deque()
        self._sizes: deque[int] = deque()
        self._bytes = 0
        self.evicted = 0
        self.rejected_adds = 0

    def _size(self, item: T) -> int:
        if self._size_fn is not None:
            return max(0, self._size_fn(item))
        return estimate_size(item)

    def add(self, item: T) -> None:
        size = self._size(item)
        if size > self.max_bytes:
            self.rejected_adds += 1
            raise LimitExceeded(
                self.name,
                len(self._items) + 1,
                self.max_entries,
                self._bytes + size,
                self.max_bytes,
            )
        while self._items and (
            len(self._items) >= self.max_entries or self._bytes + size > self.max_bytes
        ):
            self._items.popleft()
            self._bytes -= self._sizes.popleft()
            self.evicted += 1
        self._items.append(item)
        self._sizes.append(size)
        self._bytes += size

    def __iter__(self):
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def list(self) -> list[T]:
        return list(self._items)

    def snapshot(self) -> dict[str, object]:
        return {
            "name": self.name,
            "entries": len(self._items),
            "max_entries": self.max_entries,
            "bytes": self._bytes,
            "max_bytes": self.max_bytes,
            "evicted": self.evicted,
            "rejected_adds": self.rejected_adds,
        }
