from __future__ import annotations

from collections.abc import Iterable, Sequence
from itertools import product
from typing import Any, overload

import numpy as np

from . import util
from .schema import (
    GradedParameterSchema,
    ListedParameterSchema,
    ParameterSchema,
    UniformParameterSchema,
)


class Parameter(Sequence):
    name: str
    values: list[Any]

    @staticmethod
    def from_schema(name: str, schema: ParameterSchema) -> Parameter:
        if isinstance(schema, ListedParameterSchema):
            return Parameter(name, schema.values)
        if isinstance(schema, UniformParameterSchema):
            return UniformParameter(name, schema.interval, schema.num)
        if isinstance(schema, GradedParameterSchema):
            return GradedParameter(name, schema.interval, schema.num, schema.grading)
        assert False

    def __init__(self, name: str, values: list):
        self.name = name
        self.values = values

    def __len__(self) -> int:
        return len(self.values)

    @overload
    def __getitem__(self, index: int) -> Any: ...

    @overload
    def __getitem__(self, index: slice) -> Sequence[Any]: ...

    def __getitem__(self, index: int | slice) -> Any:
        return self.values[index]


class UniformParameter(Parameter):
    def __init__(self, name: str, interval: tuple[float, float], num: int):
        super().__init__(name, list(np.linspace(*interval, num=num)))


class GradedParameter(Parameter):
    def __init__(self, name: str, interval: tuple[float, float], num: int, grading: float):
        lo, hi = interval
        step = (hi - lo) * (1 - grading) / (1 - grading ** (num - 1))
        values = [lo]
        for _ in range(num - 1):
            values.append(values[-1] + step)
            step *= grading
        super().__init__(name, values)


class ParameterSpace(dict[str, Parameter]):
    groups: Sequence[Sequence[str]] = ()

    @classmethod
    def from_schema(
        cls, schema: dict[str, ParameterSchema], groups: Sequence[Sequence[str]] = ()
    ) -> ParameterSpace:
        space = cls({name: Parameter.from_schema(name, spec) for name, spec in schema.items()})
        space.groups = groups
        return space

    def _axes(
        self, names: tuple[str, ...], context: dict[str, Any]
    ) -> Iterable[tuple[Sequence[str], Sequence[int]]]:
        """Each independent axis supplies its columns and the row indices to iterate."""
        groups = {name: group for group in self.groups for name in group}
        used = set()
        for name in names:
            if name in used:
                continue
            group = groups.get(name, (name,))
            used.update(group)
            indices = range(len(self[name]))
            selected = [key for key in group if key in names]
            if len(selected) == len(group):
                yield group, indices
                continue

            # Project only the requested columns. Keep the first matching row for each
            # distinct combination so a repeated value doesn't create duplicate plots.
            fixed = [key for key in group if key not in names and key in context]
            rows = {}
            for i in indices:
                if all(self[key][i] == context[key] for key in fixed):
                    rows.setdefault(tuple(self[key][i] for key in selected), i)
            yield group, list(rows.values())

    def subspace(
        self, *names: str, context: dict[str, Any] | None = None, expand_groups: bool = False
    ) -> Iterable[dict]:
        """Iterate combinations in requested order, varying a group at its first member.

        A partial group respects its other members in context. With expand_groups, include
        the matching values of omitted members for template and plot evaluation.
        """
        if not self.groups:
            yield from util.dict_product(names, [self[name] for name in names])
            return
        axes = list(self._axes(names, context or {}))
        for indices in product(*(rows for _, rows in axes)):
            row = {key: self[key][i] for (group, _), i in zip(axes, indices) for key in group}
            yield row if expand_groups else {name: row[name] for name in names}

    def fullspace(self) -> Iterable[dict]:
        yield from self.subspace(*self.keys())

    def size(self, *names: str, context: dict[str, Any] | None = None) -> int:
        if not self.groups:
            return util.prod(len(self[name]) for name in names)
        return util.prod(len(rows) for _, rows in self._axes(names, context or {}))

    def size_fullspace(self) -> int:
        return self.size(*self.keys())
