# Copyright 2022 RTDIP
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import sys
import json
import pandas as pd
import pytest

sys.path.insert(0, ".")
from pytest_mock import MockerFixture
from src.sdk.python.rtdip_sdk.connectors import DatabricksSQLConnection
from src.sdk.python.rtdip_sdk.queries.time_series.interpolate import (
    _combine_results,
    get as interpolate_get,
)
from src.sdk.python.rtdip_sdk.queries.time_series._time_series_query_builder import (
    _interpolation_query,
)
from src.sdk.python.rtdip_sdk.queries.time_series._boundary_search import (
    extract_boundary_search_status,
)
from src.sdk.python.rtdip_sdk.queries.time_series.time_series_query_builder import (
    TimeSeriesQueryBuilder,
)
from tests.sdk.python.rtdip_sdk.queries.time_series._test_base import (
    _test_base_succeed,
    _test_base_fails,
)
from tests.sdk.python.rtdip_sdk.queries._test_utils.sdk_test_objects import (
    MOCKED_PARAMETER_DICT,
    INTERPOLATE_MOCKED_QUERY,
    INTERPOLATE_MOCKED_QUERY_CHECK_TAGS,
    MOCKED_QUERY_OFFSET_LIMIT,
    INTERPOLATE_MOCKED_QUERY_PIVOT,
    INTERPOLATE_MOCKED_QUERY_UOM,
)

MOCKED_INTERPOLATE_PARAMETER_DICT = MOCKED_PARAMETER_DICT.copy()
MOCKED_INTERPOLATE_PARAMETER_DICT["time_interval_rate"] = "15"
MOCKED_INTERPOLATE_PARAMETER_DICT["time_interval_unit"] = "minute"
MOCKED_INTERPOLATE_PARAMETER_DICT["time_zone"] = "+0000"
MOCKED_INTERPOLATE_PARAMETER_DICT["range_join_seconds"] = 900
MOCKED_INTERPOLATE_PARAMETER_DICT["pivot"] = False


def test_interpolate(mocker: MockerFixture):
    TEST_PARAMETERS = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    TEST_PARAMETERS["display_uom"] = False
    _test_base_succeed(
        mocker,
        TEST_PARAMETERS,
        INTERPOLATE_MOCKED_QUERY,
        interpolate_get,
    )


def test_interpolate_step_modes_query():
    parameters = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    legacy_query = _interpolation_query(parameters)
    assert _interpolation_query({**parameters, "step": None}) == legacy_query

    linear_query = _interpolation_query({**parameters, "step": "false"})
    assert "boundary_times AS" in linear_query
    assert "PreviousEventTime" in linear_query
    assert "NextEventTime" in linear_query
    assert "date_sub(to_date(to_timestamp(" in linear_query
    assert ")), 7) AND date_add(" in linear_query

    step_query = _interpolation_query({**parameters, "step": "true"})
    assert "CASE WHEN c.`Prev` IS NOT NULL THEN c.`Prev`.`Value`" in step_query
    assert "boundary_times AS" not in step_query
    assert "date_sub(to_date(to_timestamp(" not in step_query

    metadata_query = _interpolation_query({**parameters, "step": "metadata"})
    assert "IFNULL(m.`Step`, false)" in metadata_query
    assert "metadata_modes WHERE Step = false" in metadata_query
    assert "metadata_modes WHERE Step = true" in metadata_query
    assert metadata_query.count("`TagName` IN ('mocked-TAGNAME')") >= 2
    assert "boundary_times AS" in metadata_query
    assert "date_sub(to_date(to_timestamp(" in metadata_query
    assert "`mocked-asset_mocked-data-security-level_metadata` AS m" in metadata_query
    assert "_InterpolateBoundarySearchIncomplete" in linear_query
    assert "_InterpolateBoundarySearchIncomplete" in metadata_query

    case_insensitive_query = _interpolation_query(
        {**parameters, "step": "false", "case_insensitivity_tag_search": True}
    )
    assert "UPPER(`TagName`) IN ('MOCKED-TAGNAME')" in case_insensitive_query
    assert (
        "source_events AS (SELECT DISTINCT UPPER(`TagName`) AS `TagName`"
        in case_insensitive_query
    )

    api_query = _interpolation_query({**parameters, "step": "false", "to_json": True})
    assert "named_struct('data', struct(*)" in api_query
    assert "_InterpolateBoundarySearchIncomplete" in api_query


@pytest.mark.parametrize("window_length", [None, 1])
def test_sdk_linear_interpolation_from_source_without_metadata(mocker, window_length):
    expected = pd.DataFrame(
        {"EventTime": ["2025-01-01T00:00:00Z"], "TagName": ["tag"], "Value": [1.0]}
    )
    cursor = mocker.Mock()
    if window_length is None:
        cursor.fetch_all.side_effect = [
            pd.DataFrame(
                {
                    "TagName": ["tag"],
                    "HasPrevious": [1],
                    "HasNext": [1],
                    "HasLinear": [1],
                }
            ),
            expected,
        ]
    else:
        cursor.fetch_all.return_value = expected
    connection = mocker.Mock()
    connection.cursor.return_value = cursor

    result = (
        TimeSeriesQueryBuilder()
        .connect(connection)
        .source("catalog.sensors.events")
        .interpolate(
            tagname_filter=["tag"],
            start_date="2025-01-01T00:00:00+00:00",
            end_date="2025-01-01T01:00:00+00:00",
            time_interval_rate="15",
            time_interval_unit="minute",
            step="false",
            window_length=window_length,
        )
    )

    pd.testing.assert_frame_equal(result, expected)
    query = cursor.execute.call_args.args[0]
    assert "`catalog`.`sensors`.`events`" in query
    assert "metadata_modes" not in query
    assert cursor.close.call_count == (2 if window_length is None else 1)
    connection.close.assert_called_once()


def test_interpolate_window_length_validation():
    parameters = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    for window_length in (0, 366):
        query = _interpolation_query(
            {**parameters, "step": "false", "window_length": window_length}
        )
        assert f")), {window_length}) AND date_add(" in query

    with pytest.raises(ValueError, match="between 0 and 366"):
        _interpolation_query({**parameters, "step": "false", "window_length": 367})


@pytest.mark.parametrize("result_type", ["dataframe", "json"])
@pytest.mark.parametrize("step", ["false", "metadata"])
def test_interpolate_adaptive_boundary_search(mocker, result_type, step):
    parameters = {
        **MOCKED_INTERPOLATE_PARAMETER_DICT,
        "tag_names": ["fast", "slow", "missing"],
        "step": step,
        "case_insensitivity_tag_search": True,
    }
    probes = []
    queries = []

    def build_probe(query_parameters, window, interpolation_calendar_days):
        assert interpolation_calendar_days
        probes.append((window, query_parameters["tag_names"].copy()))
        return "probe"

    def build_query(query_parameters, query_type):
        queries.append(query_parameters.copy())
        return "interpolate"

    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._build_twa_boundary_probe",
        side_effect=build_probe,
    )
    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._query_builder",
        side_effect=build_query,
    )

    class Cursor:
        def execute(self, query):
            self.query = query

        def fetch_all(self):
            if self.query == "probe":
                window, tags = probes[-1]
                rows = [
                    {
                        "TagName": tag.upper(),
                        "HasPrevious": int(tag != "missing"),
                        "HasNext": int(
                            tag == "fast" or (tag == "slow" and window >= 30)
                        ),
                        "HasLinear": 1,
                    }
                    for tag in tags
                ]
            else:
                rows = [
                    {
                        "TagName": tag.upper(),
                        "EventTime": "2025-01-01T00:00:00Z",
                        "Value": 1.0,
                        "_InterpolateBoundarySearchIncomplete": 0,
                    }
                    for tag in queries[-1]["tag_names"]
                ]
            if result_type == "dataframe":
                return pd.DataFrame(rows)
            if self.query != "probe":
                rows = [
                    {
                        "data": {
                            k: v
                            for k, v in row.items()
                            if k != "_InterpolateBoundarySearchIncomplete"
                        },
                        "_InterpolateBoundarySearchIncomplete": 0,
                    }
                    for row in rows
                ]
            return {
                "data": ",".join(json.dumps(row) for row in rows),
                "count": len(rows),
            }

        def close(self):
            return None

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            return None

    result = interpolate_get(Connection(), parameters)
    assert probes == [
        (7, ["fast", "slow", "missing"]),
        (30, ["slow", "missing"]),
        (180, ["missing"]),
        (366, ["missing"]),
    ]
    assert [(q["_linear_window_length"], q["tag_names"]) for q in queries] == [
        (7, ["fast"]),
        (30, ["slow"]),
        (366, ["missing"]),
    ]
    rows = (
        result.to_dict("records")
        if result_type == "dataframe"
        else json.loads(f"[{result['data']}]")
    )
    assert [row["TagName"] for row in rows] == ["FAST", "MISSING", "SLOW"]
    assert all("_InterpolateBoundarySearchIncomplete" not in row for row in rows)


def test_interpolate_metadata_step_only_and_mixed_modes(mocker):
    parameters = {
        **MOCKED_INTERPOLATE_PARAMETER_DICT,
        "tag_names": ["stepped", "mixed"],
        "step": "metadata",
    }
    probes = []
    queries = []

    def build_probe(params, window, interpolation_calendar_days):
        probes.append((window, params["tag_names"].copy()))
        return "probe"

    def build_query(params, query_type):
        queries.append(params.copy())
        return "query"

    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._build_twa_boundary_probe",
        side_effect=build_probe,
    )
    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._query_builder",
        side_effect=build_query,
    )

    class Cursor:
        def execute(self, query):
            self.query = query

        def fetch_all(self):
            if self.query == "probe":
                window, tags = probes[-1]
                return pd.DataFrame(
                    [
                        {
                            "TagName": tag,
                            "HasPrevious": 1,
                            "HasNext": 1,
                            "HasPreviousEvent": int(tag == "mixed"),
                            "HasNextEvent": int(tag == "mixed" and window >= 30),
                            "IsStep": 1,
                            "HasLinear": int(tag == "mixed"),
                        }
                        for tag in tags
                    ]
                )
            return pd.DataFrame({"TagName": queries[-1]["tag_names"], "Value": [1.0]})

        def close(self):
            pass

    connection = mocker.Mock()
    connection.cursor.side_effect = Cursor
    interpolate_get(connection, parameters)
    assert probes == [(7, ["stepped", "mixed"]), (30, ["mixed"])]
    assert [(q["_linear_window_length"], q["tag_names"]) for q in queries] == [
        (7, ["stepped"]),
        (30, ["mixed"]),
    ]


@pytest.mark.parametrize(
    "option",
    [
        {"pivot": True},
        {"display_uom": True},
        {"limit": 1},
        {"offset": 1},
        {"sort": False},
    ],
)
def test_interpolate_global_output_modes_use_one_query(mocker, option):
    parameters = {
        **MOCKED_INTERPOLATE_PARAMETER_DICT,
        "tag_names": ["fast", "slow"],
        "step": "false",
        **option,
    }
    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._adaptive_windows",
        return_value={"fast": 7, "slow": 366},
    )
    builder = mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._query_builder",
        return_value="query",
    )
    cursor = mocker.Mock()
    cursor.fetch_all.return_value = pd.DataFrame({"Value": [1.0]})
    connection = mocker.Mock()
    connection.cursor.return_value = cursor
    interpolate_get(connection, parameters)
    query_parameters = builder.call_args.args[0]
    assert query_parameters["_linear_window_length"] == 366
    assert query_parameters["tag_names"] == ["fast", "slow"]
    builder.assert_called_once()


def test_interpolate_boundary_probe_uses_calendar_days_and_mixed_metadata():
    from src.sdk.python.rtdip_sdk.queries.time_series.time_weighted_average import (
        _build_twa_boundary_probe,
    )

    parameters = {
        **MOCKED_INTERPOLATE_PARAMETER_DICT,
        "start_date": "2025-05-01T12:30:00+00:00",
        "end_date": "2025-05-02T13:00:00+00:00",
        "step": "metadata",
        "include_bad_data": True,
    }
    sql = _build_twa_boundary_probe(parameters, 7, interpolation_calendar_days=True)
    assert "date_sub(to_date(to_timestamp('2025-05-01T12:30:00+00:00')), 7)" in sql
    assert "date_add(to_date(to_timestamp('2025-05-02T13:00:00+00:00')), 8)" in sql
    assert "s.`Status` <> 'Bad'" in sql
    assert "s.`Value` IS NOT NULL" in sql
    assert (
        "MAX(CASE WHEN NOT IFNULL(m.Step, false) THEN 1 ELSE 0 END) AS HasLinear" in sql
    )


def test_interpolate_combines_dataframe_json_envelopes_in_tag_order():
    frames = [
        pd.DataFrame({"Value": [json.dumps({"TagName": "B", "Value": 2})]}),
        pd.DataFrame({"Value": [json.dumps({"TagName": "A", "Value": 1})]}),
    ]
    combined = _combine_results(frames, "TagName")
    assert [json.loads(value)["TagName"] for value in combined["Value"]] == ["A", "B"]


def test_interpolate_rejects_missing_probe_results(mocker):
    parameters = {**MOCKED_INTERPOLATE_PARAMETER_DICT, "step": "false"}
    connection = mocker.Mock()
    connection.cursor.return_value.fetch_all.return_value = pd.DataFrame()
    with pytest.raises(ValueError, match="Missing interpolation boundary probe result"):
        interpolate_get(connection, parameters)


def test_interpolate_retries_if_final_boundary_status_changes(mocker):
    parameters = {**MOCKED_INTERPOLATE_PARAMETER_DICT, "step": "false"}
    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._adaptive_windows",
        return_value={parameters["tag_names"][0]: 7},
    )
    windows = []

    def build_query(query_parameters, query_type):
        windows.append(query_parameters["_linear_window_length"])
        return "query"

    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._query_builder",
        side_effect=build_query,
    )
    connection = mocker.Mock()
    connection.cursor.return_value.fetch_all.side_effect = [
        pd.DataFrame({"Value": [1], "_InterpolateBoundarySearchIncomplete": [1]}),
        pd.DataFrame({"Value": [2], "_InterpolateBoundarySearchIncomplete": [0]}),
    ]
    result = interpolate_get(connection, parameters)
    assert windows == [7, 30]
    assert result["Value"].tolist() == [2]


def test_interpolate_explicit_window_and_legacy_modes_do_not_retry(
    mocker: MockerFixture,
):
    query_parameters = []

    def build_query(parameters, query_type):
        query_parameters.append(parameters.copy())
        return str(query_type)

    mocker.patch(
        "src.sdk.python.rtdip_sdk.queries.time_series.interpolate._query_builder",
        side_effect=build_query,
    )

    class Cursor:
        def execute(self, query):
            return None

        def fetch_all(self):
            row = {"EventTime": "2025-01-01T00:00:00Z", "Value": 1.0}
            serialized = json.dumps(row, separators=(",", ":"))
            return {"data": serialized, "sample_row": serialized, "count": 1}

        def close(self):
            return None

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            return None

    explicit_window = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    explicit_window.update(
        {"step": "false", "window_length": 30, "window_length_was_provided": True}
    )
    interpolate_get(Connection(), explicit_window)
    legacy = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    interpolate_get(Connection(), legacy)

    assert len(query_parameters) == 2
    assert all(not parameters["adaptive_search"] for parameters in query_parameters)


def test_extract_boundary_search_status_from_dataframe_and_string_result():
    marker = "_InterpolateBoundarySearchIncomplete"
    frame = pd.DataFrame(
        {"Value": [json.dumps({"data": {"TagName": "tag"}, marker: 1})]}
    )
    cleaned_frame, frame_incomplete = extract_boundary_search_status(frame, marker)
    assert frame_incomplete
    assert marker not in cleaned_frame.iloc[0]["Value"]

    envelopes = [
        {"data": {"TagName": "tag-1"}, marker: 1},
        {"data": {"TagName": "tag-2"}, marker: 0},
    ]
    result = {
        "data": ",".join(json.dumps(row, separators=(",", ":")) for row in envelopes),
        "sample_row": json.dumps(envelopes[0]),
        "count": 2,
    }
    cleaned_result, result_incomplete = extract_boundary_search_status(result, marker)
    cleaned_rows = json.loads(f"[{cleaned_result['data']}]")
    assert result_incomplete
    assert len(cleaned_rows) == 2
    assert all(marker not in row for row in cleaned_rows)


def test_interpolate_null_step_uses_legacy_query(mocker: MockerFixture):
    parameters = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    parameters["step"] = "null"
    _test_base_succeed(mocker, parameters, INTERPOLATE_MOCKED_QUERY, interpolate_get)
    assert parameters["step"] is None


def test_interpolate_uom(mocker: MockerFixture):
    TEST_PARAMETERS = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    TEST_PARAMETERS["display_uom"] = True
    _test_base_succeed(
        mocker,
        TEST_PARAMETERS,
        INTERPOLATE_MOCKED_QUERY_UOM,
        interpolate_get,
    )


def test_interpolate_check_tags(mocker: MockerFixture):
    TEST_PARAMETERS = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    TEST_PARAMETERS["case_insensitivity_tag_search"] = True
    _test_base_succeed(
        mocker,
        TEST_PARAMETERS,
        INTERPOLATE_MOCKED_QUERY_CHECK_TAGS,
        interpolate_get,
    )


def test_interpolate_sample_rate_unit(mocker: MockerFixture):
    TEST_PARAMETERS = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    TEST_PARAMETERS["case_insensitivity_tag_search"] = False
    TEST_PARAMETERS["sample_rate"] = "15"
    TEST_PARAMETERS["sample_unit"] = "minute"
    _test_base_succeed(
        mocker,
        TEST_PARAMETERS,
        INTERPOLATE_MOCKED_QUERY,
        interpolate_get,
    )


def test_interpolate_pivot(mocker: MockerFixture):
    TEST_PARAMETERS = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    TEST_PARAMETERS["pivot"] = True
    _test_base_succeed(
        mocker,
        TEST_PARAMETERS,
        INTERPOLATE_MOCKED_QUERY_PIVOT,
        interpolate_get,
    )


def test_interpolate_offset_limit(mocker: MockerFixture):
    TEST_PARAMETERS = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    TEST_PARAMETERS["pivot"] = False
    TEST_PARAMETERS["offset"] = 10
    TEST_PARAMETERS["limit"] = 10
    _test_base_succeed(
        mocker,
        TEST_PARAMETERS,
        INTERPOLATE_MOCKED_QUERY + " " + MOCKED_QUERY_OFFSET_LIMIT.strip(),
        interpolate_get,
    )


def test_interpolate_fails(mocker: MockerFixture):
    _test_base_fails(mocker, MOCKED_INTERPOLATE_PARAMETER_DICT, interpolate_get)


def test_interpolate_tag_name_not_list_fails(mocker: MockerFixture):
    TEST_PARAMETERS = MOCKED_INTERPOLATE_PARAMETER_DICT.copy()
    TEST_PARAMETERS["tag_names"] = "abc"
    _test_base_fails(mocker, TEST_PARAMETERS, interpolate_get)
