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
import json
import logging
import pandas as pd
from ._boundary_search import (
    build_boundary_probe,
    probe_boundary_flags,
    unresolved_probe_tags,
)
from ._time_series_query_builder import _query_builder

_TWA_TAG_BATCH_SIZE = 100


def get(connection: object, parameters_dict: dict) -> pd.DataFrame:
    """
    A function that receives a dataframe of raw tag data and performs a time weighted averages, returning the results.

    This function requires the input of a pandas dataframe acquired via the rtdip.functions.raw() method and the user to input a dictionary of parameters. (See Attributes table below)

    Pi data points will either have step enabled (True) or step disabled (False). You can specify whether you want step to be fetched by "Pi" or you can set the step parameter to True/False in the dictionary below.

    Args:
        connection: Connection chosen by the user (Databricks SQL Connect, PYODBC SQL Connect, or deprecated TURBODBC SQL Connect)
        parameters_dict (dict): A dictionary of parameters (see Attributes table below)

    Attributes:
        business_unit (str): Business unit
        region (str): Region
        asset (str): Asset
        data_security_level (str): Level of data security
        data_type (str): Type of the data (float, integer, double, string)
        tag_names (list): List of tagname or tagnames
        start_date (str): Start date (Either a utc date in the format YYYY-MM-DD or a utc datetime in the format YYYY-MM-DDTHH:MM:SS or specify the timezone offset in the format YYYY-MM-DDTHH:MM:SS+zz:zz)
        end_date (str): End date (Either a utc date in the format YYYY-MM-DD or a utc datetime in the format YYYY-MM-DDTHH:MM:SS or specify the timezone offset in the format YYYY-MM-DDTHH:MM:SS+zz:zz)
        time_interval_rate (str): The time interval rate (numeric input)
        time_interval_unit (str): The time interval unit (second, minute, day, hour)
        window_length (int): Fixed boundary-search window in days (0-366). When omitted, corrected linear modes expand through 7, 30, 180, and 366 days; legacy modes retain the 1-day window.
        include_bad_data (bool): Include "Bad" data points with True or remove "Bad" data points with False
        step (str): "true" uses legacy step integration; "false" uses corrected linear interpolation. Explicit "metadata" uses corrected interpolation for tags with false, missing, or null Step metadata. Omitting step retains legacy metadata behavior.
        display_uom (optional bool): Display the unit of measure with True or False. Does not apply to pivoted tables. Defaults to False
        pivot (bool): Pivot the data on timestamp column with True or do not pivot the data with False
        limit (optional int): The number of rows to be returned
        offset (optional int): The number of rows to skip before returning rows
        case_insensitivity_tag_search (optional bool): Search for tags using case insensitivity with True or case sensitivity with False

    Returns:
        DataFrame: A dataframe containing the time weighted averages.

    A non-aligned end date creates a final partial interval ending at the
    requested end date for every step mode.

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

    parameters_dict.setdefault("step_was_provided", "step" in parameters_dict)
    parameters_dict.setdefault(
        "window_length_was_provided", "window_length" in parameters_dict
    )
    parameters_dict.setdefault("window_length", 1)
    if not 0 <= parameters_dict["window_length"] <= 366:
        raise ValueError("window_length must be between 0 and 366 days")
    if "step" not in parameters_dict:  # default step to metadata if not provided
        parameters_dict["step"] = "metadata"

    step_was_provided = parameters_dict.get(
        "step_was_provided", "step" in parameters_dict
    )
    adaptive_linear_search = (
        parameters_dict["step"] == "false"
        or (parameters_dict["step"] == "metadata" and step_was_provided)
    ) and not parameters_dict["window_length_was_provided"]
    search_windows = (
        [7, 30, 180, 366]
        if adaptive_linear_search
        else [parameters_dict["window_length"]]
    )

    try:
        try:
            df = None
            selected_window = search_windows[-1]
            tag_names = list(dict.fromkeys(parameters_dict["tag_names"]))
            boundary_windows = {tag: [None, None] for tag in tag_names}
            step_modes = {}
            if adaptive_linear_search:
                unresolved_tags = tag_names
                side_specific = (
                    parameters_dict["step"] in ("false", "metadata")
                    and not parameters_dict.get("pivot", False)
                    and not parameters_dict.get("display_uom", False)
                )
                for window_length in search_windows:
                    probe_parameters = {**parameters_dict, "tag_names": unresolved_tags}
                    if side_specific:
                        probe_parameters["_boundary_previous_tags"] = [
                            tag
                            for tag in unresolved_tags
                            if boundary_windows[tag][0] is None
                        ]
                        probe_parameters["_boundary_next_tags"] = [
                            tag
                            for tag in unresolved_tags
                            if boundary_windows[tag][1] is None
                        ]
                    probe = build_boundary_probe(probe_parameters, window_length)
                    cursor = connection.cursor()
                    try:
                        cursor.execute(probe)
                        probe_result = cursor.fetch_all()
                    finally:
                        cursor.close()

                    case_insensitive = parameters_dict.get(
                        "case_insensitivity_tag_search", False
                    )
                    flags = probe_boundary_flags(
                        probe_result,
                        parameters_dict.get("tagname_column", "TagName"),
                        case_insensitive,
                    )
                    for tag in unresolved_tags:
                        previous, following, is_step = flags.get(
                            tag.upper() if case_insensitive else tag,
                            (False, False, False),
                        )
                        if parameters_dict["step"] == "metadata":
                            step_modes[tag] = is_step
                        if previous and boundary_windows[tag][0] is None:
                            boundary_windows[tag][0] = window_length
                        if following and boundary_windows[tag][1] is None:
                            boundary_windows[tag][1] = window_length
                    if side_specific and flags:
                        remaining_tags = [
                            tag
                            for tag in unresolved_tags
                            if not flags.get(
                                tag.upper() if case_insensitive else tag,
                                (False, False, False),
                            )[2]
                            and None in boundary_windows[tag]
                        ]
                    else:
                        remaining_tags = unresolved_probe_tags(
                            probe_result,
                            unresolved_tags,
                            parameters_dict.get("tagname_column", "TagName"),
                            parameters_dict.get("case_insensitivity_tag_search", False),
                        )
                    unresolved_tags = remaining_tags
                    if not unresolved_tags:
                        selected_window = window_length
                        break

            split_tags = (
                len(tag_names) > 1
                and not parameters_dict.get("pivot", False)
                and not parameters_dict.get("display_uom", False)
            )

            if split_tags:
                dataframes = []
                dict_results = []
                if adaptive_linear_search and parameters_dict["step"] in (
                    "false",
                    "metadata",
                ):
                    groups = {}
                    for tag in tag_names:
                        previous, following = boundary_windows[tag]
                        windows = (
                            previous if previous is not None else selected_window,
                            (
                                0
                                if step_modes.get(tag, False)
                                else (
                                    following
                                    if following is not None
                                    else selected_window
                                )
                            ),
                        )
                        groups.setdefault(windows, []).append(tag)
                    query_groups = [
                        (previous, following, group_tags)
                        for (previous, following), group_tags in groups.items()
                    ]
                else:
                    query_groups = [(selected_window, selected_window, tag_names)]
                for previous_window, next_window, group_tags in query_groups:
                    for batch_start in range(0, len(group_tags), _TWA_TAG_BATCH_SIZE):
                        tag_batch = group_tags[
                            batch_start : batch_start + _TWA_TAG_BATCH_SIZE
                        ]
                        query_parameters = parameters_dict.copy()
                        query_parameters["tag_names"] = tag_batch
                        query_parameters["adaptive_linear_search"] = False
                        query_parameters["_linear_window_length"] = max(
                            previous_window, next_window
                        )
                        query_parameters["_linear_previous_window_length"] = (
                            previous_window
                        )
                        query_parameters["_linear_next_window_length"] = next_window
                        query_parameters["limit"] = None
                        query_parameters["offset"] = None
                        query = _query_builder(
                            query_parameters, "time_weighted_average"
                        )
                        cursor = connection.cursor()
                        try:
                            cursor.execute(query)
                            result = cursor.fetch_all()
                        finally:
                            cursor.close()

                        if isinstance(result, pd.DataFrame):
                            dataframes.append(result)
                        elif isinstance(result, dict):
                            dict_results.append(result)

                if dataframes:
                    df = pd.concat(dataframes, ignore_index=True)
                    sort_columns = [
                        column
                        for column in (
                            parameters_dict.get("tagname_column", "TagName"),
                            parameters_dict.get("timestamp_column", "EventTime"),
                        )
                        if column in df.columns
                    ]
                    if sort_columns:
                        df = df.sort_values(sort_columns, kind="stable")
                    offset = parameters_dict.get("offset") or 0
                    limit = parameters_dict.get("limit")
                    df = df.iloc[
                        offset : offset + limit if limit is not None else None
                    ].reset_index(drop=True)
                elif dict_results:
                    combined_data = []
                    for result in dict_results:
                        if not result.get("data"):
                            continue
                        rows = json.loads(f"[{result['data']}]")
                        combined_data.extend(rows)
                    tagname_column = parameters_dict.get("tagname_column", "TagName")
                    timestamp_column = parameters_dict.get(
                        "timestamp_column", "EventTime"
                    )
                    combined_data.sort(
                        key=lambda row: (
                            row.get(tagname_column) or "",
                            row.get(timestamp_column) or "",
                        )
                    )
                    offset = parameters_dict.get("offset") or 0
                    limit = parameters_dict.get("limit")
                    combined_data = combined_data[
                        offset : offset + limit if limit is not None else None
                    ]
                    df = {
                        "data": ",".join(
                            json.dumps(row, separators=(",", ":"))
                            for row in combined_data
                        ),
                        "sample_row": (
                            json.dumps(combined_data[0], separators=(",", ":"))
                            if combined_data
                            else None
                        ),
                        "count": len(combined_data),
                    }
            else:
                query_parameters = parameters_dict.copy()
                query_parameters["adaptive_linear_search"] = False
                query_parameters["_linear_window_length"] = selected_window
                query = _query_builder(query_parameters, "time_weighted_average")
                cursor = connection.cursor()
                try:
                    cursor.execute(query)
                    df = cursor.fetch_all()
                finally:
                    cursor.close()

            connection.close()
            return df
        except Exception as e:
            logging.exception("error returning dataframe")
            raise e

    except Exception as e:
        logging.exception("error with time weighted average function")
        raise e
