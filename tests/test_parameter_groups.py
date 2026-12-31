from __future__ import annotations

import pytest
from pydantic import ValidationError

from grevling import Case
from grevling.context import ContextProvider
from grevling.plotting import MockBackend
from grevling.schema.raw import CaseSchema

from .common import api_run, cli_run


def parameters(values, groups):
    schema = CaseSchema.model_validate({"parameters": values, "parameter_groups": groups}).refine()
    return ContextProvider.from_schema(schema).parameters


def test_interleaved_groups_form_independent_dimensions():
    space = parameters(
        {
            "solver": ["cg", "gmres"],
            "seed": [3, 5],
            "level": [1, 2, 3],
            "threads": [1, 8],
            "step": {"type": "uniform", "interval": [0, 1], "num": 3},
        },
        [["level", "step"], ["threads", "solver"]],
    )
    rows = list(space.fullspace())
    assert space.size_fullspace() == len(rows) == 12
    assert list(rows[0]) == ["solver", "seed", "level", "threads", "step"]
    assert [tuple(row.values()) for row in rows] == [
        (solver, seed, level, threads, step)
        for solver, threads in [("cg", 1), ("gmres", 8)]
        for seed in [3, 5]
        for level, step in [(1, 0), (2, 0.5), (3, 1)]
    ]


def test_partial_groups_project_distinct_rows_in_input_order():
    space = parameters(
        {"x": [1, 1, 2, 1], "y": ["a", "b", "a", "a"], "z": [2, 3, 4, 5]},
        [["x", "y", "z"]],
    )
    assert space.size("x") == 2
    assert space.size("y", "x") == 3
    assert list(space.subspace("y", "x")) == [
        {"y": "a", "x": 1},
        {"y": "b", "x": 1},
        {"y": "a", "x": 2},
    ]
    assert list(space.subspace("z", context={"x": 1, "y": "a"})) == [{"z": 2}, {"z": 5}]
    assert space.size("z", context={"x": 1, "y": "a"}) == 2
    assert list(space.subspace("z", context={"x": 2, "y": "b"})) == []
    assert list(space.subspace()) == [{}]
    assert space.size() == 1


def test_full_rows_allow_repeated_runs_and_preserve_independent_parameters():
    space = parameters({"x": [1, 1, 1], "y": [2, 2, 3], "seed": [1, 2]}, [["x", "y"]])
    assert space.size_fullspace() == 6
    assert list(space.subspace("y", "x")) == [{"y": 2, "x": 1}, {"y": 2, "x": 1}, {"y": 3, "x": 1}]
    assert list(space.subspace("y", expand_groups=True)) == [{"x": 1, "y": 2}, {"x": 1, "y": 3}]


def test_unrelated_parameter_lists_remain_a_cartesian_product():
    space = parameters({"a": [1, 2], "b": [3, 4]}, [])
    assert space.size_fullspace() == 4
    assert [(row["a"], row["b"]) for row in space.fullspace()] == [(1, 3), (1, 4), (2, 3), (2, 4)]


def test_subspace_evaluates_with_the_matching_group_members():
    schema = CaseSchema.model_validate(
        {
            "parameters": {"x": [1, 2, 2], "y": [10, 10, 20]},
            "parameter_groups": [["x", "y"]],
            "evaluate": {"total": "x + y"},
            "where": "total > 12",
        }
    ).refine()
    provider = ContextProvider.from_schema(schema)
    rows = list(provider.subspace("x"))
    assert [(row["x"], row["y"], row["total"]) for row in rows] == [(2, 20, 22)]
    assert not list(provider.subspace("x", context={"y": 10}))


@pytest.mark.parametrize(
    ("groups", "message"),
    [
        ([[]], "at least two"),
        ([["a"]], "at least two"),
        ([["a", "missing"]], "missing"),
        ([["a", "a"]], "more than once"),
        ([["a", "b"], ["b", "c"]], "more than once"),
        ([["a", "short"]], "same length"),
        ([["empty", "empty2"]], "empty"),
    ],
)
def test_invalid_parameter_groups_fail_when_loading(groups, message):
    with pytest.raises(ValidationError, match=message):
        parameters({"a": [1, 2], "b": [1, 2], "c": [1, 2], "short": [1], "empty": [], "empty2": []}, groups)


@pytest.mark.parametrize("runner", [api_run(), cli_run()])
@pytest.mark.parametrize("suffix", [".yaml", ".gold"])
def test_run_collect_and_reload_grouped_parameters(tmp_path, runner, suffix):
    path = tmp_path / f"grevling{suffix}"
    if suffix == ".gold":
        config = """
        {
            parameters: {x: [1, 2], y: [10, 20], seed: [0, 1]},
            parameter_groups: [["x", "y"]],
            evaluate: {|x, y, seed|} {total: x + y + seed},
            where: {|total|} total != 12,
            script: {|x, y|} ["echo ${x} ${y}"],
        }
        """
    else:
        config = """
        parameters: {x: [1, 2], y: [10, 20], seed: [0, 1]}
        parameter_groups: [[x, y]]
        evaluate: {total: x + y + seed}
        where: total != 12
        script: ["echo ${x} ${y}"]
        """
    path.write_text(config)
    runner(path)
    with Case(path) as case:
        data = case.load_dataframe().sort_index()
        assert list(data.index) == [0, 1, 2]
        assert data[["x", "y", "seed", "total"]].values.tolist() == [
            [1, 10, 0, 11],
            [2, 20, 0, 22],
            [2, 20, 1, 23],
        ]
        assert (case.storagepath / "1" / ".grevling" / "echo.stdout").read_text().strip() == "2 20"


def test_fixed_and_categorized_group_members_only_plot_valid_pairs(tmp_path, monkeypatch):
    path = tmp_path / "grevling.yaml"
    path.write_text("""
        parameters:
          machine: [local, local, cluster]
          solver: [cg, gmres, gmres]
          step: [1, 2]
        parameter_groups: [[machine, solver]]
        script: ["echo ok"]
        plots:
          - parameters: {machine: fixed, solver: category, step: variate}
            format: [mock]
            filename: ${machine}
            legend: ${solver}
            yaxis: step
        """)
    monkeypatch.setattr(MockBackend, "plots", [])
    api_run(post=["collect", "plot"])(path)
    local, cluster = MockBackend.plots
    assert [p.meta["filename"] for p in (local, cluster)] == ["local", "cluster"]
    assert [(s["legend"], s["color"]) for s in local.objects] == [("cg", "blue"), ("gmres", "red")]
    assert [(s["legend"], s["color"]) for s in cluster.objects] == [("gmres", "red")]
    assert list(cluster.objects[0]["x"]) == [1, 2]
