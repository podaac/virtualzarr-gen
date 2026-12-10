"""icechunk_pipeline/icechunk_append.py: deciding how incoming granules map onto a store."""

import numpy as np
import pytest
import xarray as xr

from icechunk_pipeline.icechunk_append import (
    NonRegularGridError,
    build_write_plan,
    dedupe_urls,
)


def incoming(*times, dim="time"):
    """A tiny dataset whose `dim` coordinate holds the given values."""
    values = np.asarray(times, dtype="float64")
    return xr.Dataset({"v": (dim, np.arange(values.size, dtype="float64"))}, coords={dim: values})


# --------------------------------------------------------------------------- #
# build_write_plan
# --------------------------------------------------------------------------- #

def test_first_write_to_an_empty_store_is_a_sorted_append():
    plan = build_write_plan(incoming(30, 10, 20), existing=None)
    assert plan.mode == "append"
    assert plan.needs_reindex is False
    assert plan.target_values.tolist() == [10, 20, 30]
    # positions index into the incoming dataset, in ascending coordinate order
    assert plan.new_positions == [1, 2, 0]
    assert plan.existing_values is None


def test_an_empty_existing_array_counts_as_an_empty_store():
    plan = build_write_plan(incoming(1, 2), existing=np.array([]))
    assert plan.mode == "append" and plan.n_new == 2 and plan.existing_values is None


def test_new_granules_after_the_end_are_a_plain_append():
    plan = build_write_plan(incoming(40, 50), existing=np.array([10.0, 20.0, 30.0]))
    assert plan.mode == "append"
    assert plan.needs_reindex is False
    assert (plan.n_new, plan.n_region) == (2, 0)
    assert plan.target_values.tolist() == [10, 20, 30, 40, 50]


def test_a_granule_before_the_end_needs_an_insert():
    plan = build_write_plan(incoming(15), existing=np.array([10.0, 20.0, 30.0]))
    assert plan.mode == "insert"
    assert plan.needs_reindex is True
    assert plan.target_values.tolist() == [10, 15, 20, 30]


def test_a_gap_filling_granule_is_an_insert_even_with_a_tail_append_alongside():
    plan = build_write_plan(incoming(15, 40), existing=np.array([10.0, 20.0, 30.0]))
    assert plan.mode == "insert"
    assert plan.target_values.tolist() == [10, 15, 20, 30, 40]


def test_a_granule_already_in_the_store_is_an_in_place_overwrite():
    plan = build_write_plan(incoming(20), existing=np.array([10.0, 20.0, 30.0]))
    assert plan.mode == "region-only"
    assert (plan.n_new, plan.n_region) == (0, 1)
    assert plan.present_positions == [0]
    assert plan.needs_reindex is False


def test_a_mix_of_present_and_new_granules_is_split_correctly():
    plan = build_write_plan(incoming(20, 40, 30), existing=np.array([10.0, 20.0, 30.0]))
    assert plan.mode == "append"
    assert plan.n_region == 2 and plan.n_new == 1
    assert plan.new_positions == [1]            # the value 40
    assert sorted(plan.present_positions) == [0, 2]


def test_new_positions_are_in_ascending_coordinate_order():
    plan = build_write_plan(incoming(60, 40, 50), existing=np.array([10.0]))
    assert [incoming(60, 40, 50)["time"].values[p] for p in plan.new_positions] == [40, 50, 60]


def test_duplicate_incoming_coordinates_are_rejected():
    with pytest.raises(ValueError, match="duplicate 'time' coordinates"):
        build_write_plan(incoming(10, 10, 20), existing=np.array([5.0]))


def test_the_duplicate_check_applies_to_an_empty_store_too():
    with pytest.raises(ValueError, match="duplicate"):
        build_write_plan(incoming(10, 10), existing=None)


def test_missing_coordinate_is_rejected():
    ds = xr.Dataset({"v": ("time", [1.0, 2.0])})  # no coordinate values
    with pytest.raises(ValueError, match="no 'time' coordinate"):
        build_write_plan(ds, existing=None)


def test_a_two_dimensional_coordinate_is_rejected():
    ds = xr.Dataset({"v": (("x", "y"), np.zeros((2, 2)))},
                    coords={"t": (("x", "y"), np.zeros((2, 2)))})
    with pytest.raises(ValueError, match="1-D"):
        build_write_plan(ds, existing=None, dimension="t")


def test_a_custom_dimension_name_is_used():
    plan = build_write_plan(incoming(5, 6, dim="granule"), existing=np.array([1.0]), dimension="granule")
    assert plan.dimension == "granule" and plan.mode == "append"


def test_an_empty_plan_reports_empty():
    # nothing present, nothing new: only possible with an empty incoming dataset
    plan = build_write_plan(incoming(), existing=np.array([1.0]))
    assert plan.is_empty


# --------------------------------------------------------------------------- #
# The handler relies on these properties
# --------------------------------------------------------------------------- #

def test_a_non_regular_grid_error_counts_as_a_permanent_value_error():
    """The Lambda dead-letters ValueError at once; this error must be one of them."""
    assert issubclass(NonRegularGridError, ValueError)


# --------------------------------------------------------------------------- #
# dedupe_urls
# --------------------------------------------------------------------------- #

def test_dedupe_urls_keeps_the_first_occurrence_in_order():
    urls = ["s3://b/a.nc", "s3://b/b.nc", "s3://b/a.nc", "s3://b/c.nc", "s3://b/b.nc"]
    assert dedupe_urls(urls) == ["s3://b/a.nc", "s3://b/b.nc", "s3://b/c.nc"]


def test_dedupe_urls_handles_empty_and_unique_input():
    assert dedupe_urls([]) == []
    assert dedupe_urls(["x", "y"]) == ["x", "y"]


def test_dedupe_urls_does_not_modify_its_input():
    urls = ["a", "a"]
    dedupe_urls(urls)
    assert urls == ["a", "a"]
