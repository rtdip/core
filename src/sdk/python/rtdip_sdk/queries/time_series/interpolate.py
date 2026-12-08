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

import logging
import json
import pandas as pd
from ._boundary_search import (
    build_boundary_probe,
    extract_boundary_search_status,
    probe_boundary_flags,
)
from .._utilities_query_builder import _parse_dates
from ._time_series_query_builder import _query_builder


def _execute(connection, query):
    cursor = connection.cursor()
    try:
        cursor.execute(query)
        return cursor.fetch_all()
    finally:
        cursor.close()


def _adaptive_windows(connection, parameters, search_windows):
    tags = list(dict.fromkeys(parameters["tag_names"]))
    remaining = tags
    windows = {}
    case_insensitive = parameters.get("case_insensitivity_tag_search", False)
    tag_column = parameters.get("tagname_column", "TagName")
    parsed_parameters = _parse_dates(parameters.copy())
    for window in search_windows:
        probe_parameters = {**parsed_parameters, "tag_names": remaining}
        probe = build_boundary_probe(probe_parameters, window, calendar_day_bounds=True)
        flags = probe_boundary_flags(
            _execute(connection, probe),
            tag_column,
            case_insensitive,
            include_linear=True,
        )
        unresolved = []
        for tag in remaining:
            key = tag.upper() if case_insensitive else tag
            if key not in flags:
                raise ValueError(
                    f"Missing interpolation boundary probe result for {tag}"
                )
            previous, following, _, has_linear = flags[key]
            if not has_linear or (previous and following):
                windows[tag] = window
            else:
                unresolved.append(tag)
        remaining = unresolved
        if not remaining:
            break
    for tag in remaining:
        windows[tag] = search_windows[-1]
    return windows


def _combine_results(results, tag_column):
    if all(isinstance(result, pd.DataFrame) for result in results):
        frame = pd.concat(results, ignore_index=True)
        if frame.empty:
            return frame
        if tag_column in frame.columns:
            return frame.sort_values(tag_column, kind="stable").reset_index(drop=True)
        if "Value" in frame.columns:
            rows = [
                json.loads(value) if isinstance(value, str) else value
                for value in frame["Value"]
            ]
            order = sorted(range(len(rows)), key=lambda index: rows[index][tag_column])
            return frame.iloc[order].reset_index(drop=True)
        raise ValueError(f"Interpolation result is missing {tag_column}")
    if all(isinstance(result, dict) for result in results):
        rows = []
        for result in results:
            if result.get("data"):
                rows.extend(json.loads(f"[{result['data']}]"))
        rows.sort(key=lambda row: row[tag_column])
        return {
            "data": ",".join(json.dumps(row, separators=(",", ":")) for row in rows),
            "sample_row": json.dumps(rows[0], separators=(",", ":")) if rows else None,
            "count": len(rows),
        }
    raise TypeError("Interpolation query groups returned incompatible result types")


def get(connection: object, parameters_dict: dict) -> pd.DataFrame:
    """
    An RTDIP interpolation function that is intertwined with the RTDIP Resampling function.

    The Interpolation function will forward fill, backward fill or linearly interpolate the resampled data depending users specified interpolation method.

    This function requires the user to input a dictionary of parameters. (See Attributes table below.)

    Args:
        connection: Connection chosen by the user (Databricks SQL Connect, PYODBC SQL Connect, or deprecated TURBODBC SQL Connect)
        parameters_dict: A dictionary of parameters (see Attributes table below)

    Attributes:
        business_unit (str): Business unit of the data
        region (str): Region
        asset (str):  Asset
        data_security_level (str): Level of data security
        data_type (str): Type of the data (float, integer, double, string)
        tag_names (list): List of tagname or tagnames ["tag_1", "tag_2"]
        start_date (str): Start date (Either a date in the format YY-MM-DD or a datetime in the format YYY-MM-DDTHH:MM:SS or specify the timezone offset in the format YYYY-MM-DDTHH:MM:SS+zz:zz)
        end_date (str): End date (Either a date in the format YY-MM-DD or a datetime in the format YYY-MM-DDTHH:MM:SS or specify the timezone offset in the format YYYY-MM-DDTHH:MM:SS+zz:zz)
        time_interval_rate (str): The time interval rate (numeric input)
        time_interval_unit (str): The time interval unit (second, minute, day, hour)
        step (optional str): Omit or pass null to retain the current linear interpolation. Explicit true uses step-hold interpolation, false uses linear interpolation, and metadata selects the method from each tag's Step metadata.
        window_length (optional int): Fixed boundary-search window in days (0-366). When omitted, explicit false/metadata modes expand through 7, 30, 180, and 366 days. Omitted/null/true retain the existing time-gradient buffer.
        include_bad_data (bool): Include "Bad" data points with True or remove "Bad" data points with False
        pivot (bool): Pivot the data on timestamp column with True or do not pivot the data with False
        display_uom (optional bool): Display the unit of measure with True or False. Does not apply to pivoted tables. Defaults to False
        limit (optional int): The number of rows to be returned
        offset (optional int): The number of rows to skip before returning rows
        sort (optional bool): Sort the data in ascending order by the TagName and Timestamp columns or, if pivot is True, by the Timestamp column
        case_insensitivity_tag_search (optional bool): Search for tags using case insensitivity with True or case sensitivity with False

    Returns:
        DataFrame: A resampled and interpolated dataframe.

    !!! warning
        **Time Gradient Buffering**

        The interpolation query automatically expands the requested date range with a time-based buffer to ensure accurate interpolation at the boundaries. The buffer size depends on the `time_interval_unit`:

        - **minute**: ±5 minutes
        - **second**: ±60 seconds
        - **hour**: ±1 hour
        - **day**: ±1 day

        **Example**: If you request data from 2024-01-01 00:00:00 to 2024-01-01 23:59:59 with minute intervals, the query will fetch data from 2023-12-31 23:55:00 to 2024-01-02 00:04:59. Only data within your requested range will be returned, but the buffer ensures interpolated values at your boundaries are accurate.

        **Important**: In cases where data collection is infrequent (e.g., sparse sensor data), the default buffer boundaries may not cover sufficient historical/future data points for accurate interpolation. If you encounter interpolation gaps or inaccurate boundary values, consider expanding your query window to include more data around your requested date range. This ensures sufficient data points exist within the buffer for computing accurate interpolated values.

    !!! warning
        Setting `case_insensitivity_tag_search` to True will result in a longer query time.

    !!! Note
        `display_uom` True will not work in conjunction with `pivot` set to True.

    """
    if isinstance(parameters_dict["tag_names"], list) is False:
        raise ValueError("tag_names must be a list")

    if "pivot" in parameters_dict and "display_uom" in parameters_dict:
        if parameters_dict["pivot"] is True and parameters_dict["display_uom"] is True:
            raise ValueError("pivot True and display_uom True cannot be used together")

    step = parameters_dict.get("step")
    if isinstance(step, str):
        step = None if step.lower() == "null" else step.lower()
    if step not in (None, "true", "false", "metadata"):
        raise ValueError("step must be one of: true, false, metadata, or null")
    parameters_dict["step"] = step
    parameters_dict.setdefault(
        "window_length_was_provided", "window_length" in parameters_dict
    )
    parameters_dict.setdefault("window_length", 7)
    if not 0 <= parameters_dict["window_length"] <= 366:
        raise ValueError("window_length must be between 0 and 366 days")
    adaptive_search = (
        step in ("false", "metadata")
        and not parameters_dict["window_length_was_provided"]
    )
    search_windows = (
        [7, 30, 180, 366] if adaptive_search else [parameters_dict["window_length"]]
    )

    try:
        try:
            tag_names = list(dict.fromkeys(parameters_dict["tag_names"]))
            if adaptive_search and tag_names:
                windows = _adaptive_windows(connection, parameters_dict, search_windows)
                split = (
                    len(tag_names) > 1
                    and not parameters_dict.get("pivot", False)
                    and not parameters_dict.get("display_uom", False)
                    and parameters_dict.get("sort", True)
                    and parameters_dict.get("limit") is None
                    and parameters_dict.get("offset") is None
                )
                if split:
                    groups = {}
                    for tag in tag_names:
                        groups.setdefault(windows[tag], []).append(tag)
                    query_groups = [(window, tags) for window, tags in groups.items()]
                else:
                    query_groups = [(max(windows.values()), tag_names)]
            else:
                query_groups = [(search_windows[0], tag_names)]

            results = []
            for window_length, group_tags in query_groups:
                final_windows = (
                    [window for window in search_windows if window >= window_length]
                    if adaptive_search
                    else [window_length]
                )
                for final_window in final_windows:
                    query_parameters = parameters_dict.copy()
                    query_parameters["tag_names"] = group_tags
                    query_parameters["adaptive_search"] = adaptive_search
                    if adaptive_search:
                        query_parameters["_linear_window_length"] = final_window
                    query = _query_builder(query_parameters, "interpolate")
                    result, incomplete = extract_boundary_search_status(
                        _execute(connection, query),
                        "_InterpolateBoundarySearchIncomplete",
                    )
                    if not incomplete:
                        break
                results.append(result)
            df = (
                results[0]
                if len(results) == 1
                else _combine_results(
                    results, parameters_dict.get("tagname_column", "TagName")
                )
            )
            connection.close()
            return df
        except Exception as e:
            logging.exception("error returning dataframe")
            raise e

    except Exception as e:
        logging.exception("error with interpolate function")
        raise e
