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

from jinja2 import Template
import datetime
import logging
from datetime import datetime, time
from .._utilities_query_builder import (
    _is_date_format,
    _parse_date,
    _parse_dates,
    _convert_to_seconds,
)

TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S%z"
seconds_per_unit = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}


def _build_sql_cte_statement(sql_query_list):
    sql_cte_query = ", ".join(
        [sql_query["sql_query"] for sql_query in sql_query_list[:-1]],
    )

    sql_cte_query = " ".join(["WITH", sql_cte_query])

    if len(sql_cte_query) > 1:
        sql_cte_query = " ".join([sql_cte_query, sql_query_list[-1]["sql_query"]])

    return sql_cte_query


def _window_start_time_offset(start_date, time_interval_rate, time_interval_unit: str):
    time_interval_rate_number = float(time_interval_rate)

    if "day" in time_interval_unit:
        time_interval_rate_seconds = time_interval_rate_number * 24 * 3600
    elif "hour" in time_interval_unit:
        time_interval_rate_seconds = time_interval_rate_number * 3600
    elif "minute" in time_interval_unit:
        time_interval_rate_seconds = time_interval_rate_number * 60
    elif "second" in time_interval_unit:
        time_interval_rate_seconds = time_interval_rate_number

    # Calculate Offset for startTime parameter

    offset_start_time = (
        datetime.strptime(start_date, TIMESTAMP_FORMAT).timestamp()
        % time_interval_rate_seconds
    )

    offset_start_time = f"{int(offset_start_time)} second"
    return offset_start_time


def _build_raw_query(
    sql_query_name,
    timestamp_column,
    tagname_column,
    status_column,
    value_column,
    start_date,
    end_date,
    time_zone,
    time_interval_rate=None,
    time_interval_unit=None,
    agg_method=None,
    deduplicate=None,
    source=None,
    business_unit=None,
    asset=None,
    data_security_level=None,
    data_type=None,
    tag_names=None,
    include_status=None,
    include_bad_data=None,
    case_insensitivity_tag_search=None,
    sort=True,
):
    # Select
    raw_query_sql = f"{sql_query_name} AS (SELECT"
    if agg_method == "avg" or deduplicate == True:
        raw_query_sql = " ".join([raw_query_sql, "DISTINCT"])

    # Event Time
    raw_query_sql = " ".join(
        [
            raw_query_sql,
            f"from_utc_timestamp(date_trunc('millisecond',`{timestamp_column}`), '{time_zone}') AS `{timestamp_column}`,",
        ]
    )
    if time_interval_rate is not None:
        window_offset_start_time = _window_start_time_offset(
            start_date=start_date,
            time_interval_rate=time_interval_rate,
            time_interval_unit=time_interval_unit,
        )
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"window(from_utc_timestamp(date_trunc('millisecond',`{timestamp_column}`), '{time_zone}'), '{time_interval_rate} {time_interval_unit}', '{time_interval_rate} {time_interval_unit}', '{window_offset_start_time}') AS `window`,",
            ]
        )

    # Tag Name
    raw_query_sql = " ".join([raw_query_sql, f"`{tagname_column}`,"])

    # Status
    if include_status == True:
        raw_query_sql = " ".join([raw_query_sql, f"`{status_column}`,"])
    else:
        raw_query_sql = " ".join([raw_query_sql, "'Good' AS `Status`,"])

    # Value
    raw_query_sql = " ".join([raw_query_sql, f"`{value_column}` FROM"])

    if source is not None:
        raw_query_sql = " ".join([raw_query_sql, f"`{source.lower()}`"])
    else:
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_events_{data_type.lower()}`",
            ]
        )

    # Where
    to_timestamp = (
        f"to_timestamp('{end_date}')"
        if time_interval_rate is None
        else f"timestampadd({time_interval_unit}, {time_interval_rate}, to_timestamp('{end_date}'))"
    )

    raw_query_sql = " ".join(
        [
            raw_query_sql,
            f"WHERE `{timestamp_column}` BETWEEN to_timestamp('{start_date}') AND {to_timestamp} AND",
        ]
    )

    if case_insensitivity_tag_search == True:
        quoted_tag_names = "', '".join([tag.upper() for tag in tag_names])
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"UPPER(`{tagname_column}`) IN ('{quoted_tag_names}')",
            ]
        )
    else:
        quoted_tag_names = "', '".join(tag_names)
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"`{tagname_column}` IN ('{quoted_tag_names}')",
            ]
        )

    if include_status == True and include_bad_data == False:
        raw_query_sql = " ".join([raw_query_sql, f"AND `{status_column}` <> 'Bad'"])

    if sort == True:
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"ORDER BY `{tagname_column}`, `{timestamp_column}`",
            ]
        )
    raw_query_sql += ")"

    return raw_query_sql


def _build_raw_query_for_interpolate(
    sql_query_name,
    timestamp_column,
    tagname_column,
    status_column,
    value_column,
    start_date,
    end_date,
    time_zone,
    time_interval_unit,
    deduplicate=None,
    source=None,
    business_unit=None,
    asset=None,
    data_security_level=None,
    data_type=None,
    tag_names=None,
    include_status=None,
    include_bad_data=None,
    case_insensitivity_tag_search=None,
    sort=True,
):
    """Build raw query for interpolation - same as _build_raw_query but with time gradient buffering.

    Time gradient buffering expands the query range to ensure accurate interpolation at boundaries.
    For each time_interval_unit, a corresponding buffer is applied:
    - minute → ±5 minutes
    - second → ±60 seconds
    - hour → ±1 hour
    - day → ±1 day

    This ensures we have data points just outside the requested range for proper linear interpolation
    at the boundary timestamps. Only data within the original requested range is returned to the user.
    """
    # Determine time gradient based on time_interval_unit
    time_gradient_map = {
        "minute": (5, "minute"),
        "second": (60, "second"),
        "hour": (1, "hour"),
        "day": (1, "day"),
    }

    gradient_value, gradient_unit = time_gradient_map.get(
        time_interval_unit, (5, "minute")
    )

    # Select
    raw_query_sql = f"{sql_query_name} AS (SELECT"
    if deduplicate == True:
        raw_query_sql = " ".join([raw_query_sql, "DISTINCT"])

    # Event Time
    raw_query_sql = " ".join(
        [
            raw_query_sql,
            f"from_utc_timestamp(date_trunc('millisecond',`{timestamp_column}`), '{time_zone}') AS `{timestamp_column}`,",
        ]
    )

    # Tag Name
    raw_query_sql = " ".join([raw_query_sql, f"`{tagname_column}`,"])

    # Status
    if include_status == True:
        raw_query_sql = " ".join([raw_query_sql, f"`{status_column}`,"])
    else:
        raw_query_sql = " ".join([raw_query_sql, "'Good' AS `Status`,"])

    # Value
    raw_query_sql = " ".join([raw_query_sql, f"`{value_column}` FROM"])

    if source is not None:
        raw_query_sql = " ".join([raw_query_sql, f"`{source.lower()}`"])
    else:
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_events_{data_type.lower()}`",
            ]
        )

    # Where - time gradient buffering for accurate boundary interpolation
    # Expands query range by ±gradient_value in gradient_unit to fetch data outside the requested range
    # This ensures linear interpolation at boundary timestamps has sufficient context
    # Example: for minute intervals, query range is expanded by ±5 minutes = ±300 seconds
    raw_query_sql = " ".join(
        [
            raw_query_sql,
            f"WHERE `{timestamp_column}` BETWEEN",
            f"timestampadd({gradient_unit}, -{gradient_value}, to_timestamp('{start_date}'))",
            f"AND",
            f"timestampadd({gradient_unit}, {gradient_value}, to_timestamp('{end_date}'))",
            "AND",
        ]
    )

    if case_insensitivity_tag_search == True:
        quoted_tag_names = "', '".join([tag.upper() for tag in tag_names])
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"UPPER(`{tagname_column}`) IN ('{quoted_tag_names}')",
            ]
        )
    else:
        quoted_tag_names = "', '".join(tag_names)
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"`{tagname_column}` IN ('{quoted_tag_names}')",
            ]
        )

    if include_status == True and include_bad_data == False:
        raw_query_sql = " ".join([raw_query_sql, f"AND `{status_column}` <> 'Bad'"])

    if sort == True:
        raw_query_sql = " ".join(
            [
                raw_query_sql,
                f"ORDER BY `{tagname_column}`, `{timestamp_column}`",
            ]
        )
    raw_query_sql += ")"

    return raw_query_sql


def _build_linear_interpolate_raw_ctes(
    timestamp_column,
    tagname_column,
    status_column,
    value_column,
    start_date,
    end_date,
    time_zone,
    time_interval_unit,
    window_length,
    source,
    business_unit,
    asset,
    data_security_level,
    data_type,
    tag_names,
    include_status,
    include_bad_data,
    case_insensitivity_tag_search,
    step,
    metadata_source,
    metadata_tagname_column,
    adaptive_search=False,
):
    """Fetch real interpolation boundaries only for explicit linear modes."""
    time_gradient_map = {
        "minute": (5, "minute"),
        "second": (60, "second"),
        "hour": (1, "hour"),
        "day": (1, "day"),
    }
    gradient_value, gradient_unit = time_gradient_map.get(
        time_interval_unit, (5, "minute")
    )
    source_table = (
        f"`{source.lower()}`"
        if source is not None
        else f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_events_{data_type.lower()}`"
    )
    metadata_table = (
        f"{metadata_source.lower()}"
        if metadata_source is not None
        else f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_metadata`"
    )
    status_sql = f"`{status_column}`" if include_status else "'Good' AS `Status`"
    bad_filter = (
        f" AND `{status_column}` <> 'Bad'"
        if include_status and not include_bad_data
        else ""
    )
    quoted_tag_names = "', '".join(
        tag.upper() if case_insensitivity_tag_search else tag for tag in tag_names
    )
    requested_tag_filter = (
        f"UPPER(`{tagname_column}`) IN ('{quoted_tag_names}')"
        if case_insensitivity_tag_search
        else f"`{tagname_column}` IN ('{quoted_tag_names}')"
    )
    selected_tag = (
        f"UPPER(`{tagname_column}`) AS `{tagname_column}`"
        if case_insensitivity_tag_search
        else f"`{tagname_column}`"
    )
    if case_insensitivity_tag_search:
        metadata_tag_filter = f"UPPER(`{tagname_column}`) IN (SELECT UPPER(`{tagname_column}`) FROM metadata_modes WHERE Step = false)"
        step_tag_filter = f"UPPER(`{tagname_column}`) IN (SELECT UPPER(`{tagname_column}`) FROM metadata_modes WHERE Step = true)"
    else:
        metadata_tag_filter = f"`{tagname_column}` IN (SELECT `{tagname_column}` FROM metadata_modes WHERE Step = false)"
        step_tag_filter = f"`{tagname_column}` IN (SELECT `{tagname_column}` FROM metadata_modes WHERE Step = true)"

    source_events = (
        f"source_events AS (SELECT DISTINCT {selected_tag}, `{timestamp_column}` AS _SourceTime, "
        f"from_utc_timestamp(date_trunc('millisecond', `{timestamp_column}`), '{time_zone}') AS `{timestamp_column}`, "
        f"{status_sql}, `{value_column}` FROM {source_table} WHERE "
    )

    boundary_flags = (
        f", MAX(CASE WHEN _SourceTime <= to_timestamp('{start_date}') AND `{status_column if include_status else 'Status'}` <> 'Bad' AND `{value_column}` IS NOT NULL THEN 1 ELSE 0 END) AS HasPrevious, "
        f"MAX(CASE WHEN _SourceTime >= to_timestamp('{end_date}') AND `{status_column if include_status else 'Status'}` <> 'Bad' AND `{value_column}` IS NOT NULL THEN 1 ELSE 0 END) AS HasNext "
        if adaptive_search
        else ""
    )
    boundary_times = (
        f"boundary_times AS (SELECT `{tagname_column}`, "
        f"MAX(CASE WHEN _SourceTime < to_timestamp('{start_date}') THEN _SourceTime END) AS PreviousEventTime, "
        f"MIN(CASE WHEN _SourceTime > to_timestamp('{end_date}') THEN _SourceTime END) AS NextEventTime "
        + boundary_flags
        + "FROM source_events GROUP BY `"
        + tagname_column
        + "`)"
    )
    boundary_status_cte = ""
    if adaptive_search:
        requested_tags = "requested_tags" if step == "false" else "metadata_modes"
        boundary_tag_join = (
            f"UPPER(requested.`{tagname_column}`) = UPPER(bounds.`{tagname_column}`)"
            if case_insensitivity_tag_search
            else f"requested.`{tagname_column}` = bounds.`{tagname_column}`"
        )
        boundary_status_cte = (
            f"boundary_status AS (SELECT requested.`{tagname_column}`, "
            "CASE WHEN bounds.HasPrevious = 1 AND bounds.HasNext = 1 THEN 0 ELSE 1 END "
            f"AS BoundarySearchIncomplete FROM {requested_tags} requested "
            f"LEFT JOIN boundary_times bounds ON {boundary_tag_join}"
            + (" WHERE requested.Step = false" if step == "metadata" else "")
            + ")"
        )
    requested_tags_cte = (
        f"requested_tags AS (SELECT explode(array('{quoted_tag_names}')) AS `{tagname_column}`), "
        if adaptive_search and step == "false"
        else ""
    )

    linear_search_filter = (
        f"to_date(`{timestamp_column}`) BETWEEN date_sub(to_date(to_timestamp('{start_date}')), "
        f"{window_length}) AND date_add(to_date(to_timestamp('{end_date}')), {window_length})"
    )
    linear_event_filter = (
        f"to_date(events._SourceTime) BETWEEN date_sub(to_date(to_timestamp('{start_date}')), "
        f"{window_length}) AND date_add(to_date(to_timestamp('{end_date}')), {window_length})"
    )
    step_buffer_filter = (
        f"`{timestamp_column}` BETWEEN timestampadd({gradient_unit}, -{gradient_value}, "
        f"to_timestamp('{start_date}')) AND timestampadd({gradient_unit}, {gradient_value}, "
        f"to_timestamp('{end_date}'))"
    )
    raw_select = (
        f"SELECT DISTINCT events.`{tagname_column}`, events.`{timestamp_column}`, "
        f"events.`{status_column if include_status else 'Status'}`, events.`{value_column}` "
    )

    if step == "false":
        return (
            requested_tags_cte
            + source_events
            + requested_tag_filter
            + f" AND {linear_search_filter}"
            + bad_filter
            + "), "
            + boundary_times
            + (", " + boundary_status_cte if adaptive_search else "")
            + ", raw AS ("
            + raw_select
            + f"FROM source_events events LEFT JOIN boundary_times bounds ON events.`{tagname_column}` = bounds.`{tagname_column}` "
            + f"WHERE {linear_event_filter} OR events._SourceTime = bounds.PreviousEventTime OR events._SourceTime = bounds.NextEventTime)"
        )

    metadata_join = (
        f"UPPER(requested.`{tagname_column}`) = UPPER(m.`{metadata_tagname_column}`)"
        if case_insensitivity_tag_search
        else f"requested.`{tagname_column}` = m.`{metadata_tagname_column}`"
    )
    metadata_modes = (
        f"metadata_modes AS (SELECT requested.`{tagname_column}`, IFNULL(m.`Step`, false) AS Step "
        f"FROM (SELECT explode(array('{quoted_tag_names}')) AS `{tagname_column}`) requested "
        f"LEFT JOIN {metadata_table} AS m ON {metadata_join})"
    )
    linear_events = (
        source_events
        + metadata_tag_filter
        + f" AND {requested_tag_filter}"
        + f" AND {linear_search_filter}"
        + bad_filter
        + "), "
        + boundary_times
        + (", " + boundary_status_cte if adaptive_search else "")
        + ", linear_raw AS ("
        + raw_select
        + f"FROM source_events events LEFT JOIN boundary_times bounds ON events.`{tagname_column}` = bounds.`{tagname_column}` "
        + f"WHERE {linear_event_filter} OR events._SourceTime = bounds.PreviousEventTime OR events._SourceTime = bounds.NextEventTime)"
    )
    step_events = (
        f"step_raw AS (SELECT DISTINCT {selected_tag}, "
        f"from_utc_timestamp(date_trunc('millisecond', `{timestamp_column}`), '{time_zone}') AS `{timestamp_column}`, "
        f"{status_sql}, `{value_column}` FROM {source_table} WHERE {step_buffer_filter} "
        f"AND {requested_tag_filter} AND {step_tag_filter}{bad_filter})"
    )
    return (
        metadata_modes
        + ", "
        + linear_events
        + ", "
        + step_events
        + ", raw AS (SELECT * FROM linear_raw UNION ALL SELECT * FROM step_raw)"
    )


def _build_resample_query(
    sql_query_list,
    sql_query_name,
    timestamp_column,
    tagname_column,
    value_column,
    tag_names,
    start_date,
    end_date,
    time_zone,
    time_interval_rate,
    time_interval_unit,
    agg_method,
    case_insensitivity_tag_search,
    fill=False,
    sort=True,
):
    parent_sql_query_name = sql_query_list[-1]["query_name"]

    from_sql = parent_sql_query_name
    timestamp_sql = f"{parent_sql_query_name}.`window`.start"
    tagname_sql = f"{parent_sql_query_name}.`{tagname_column}`"
    groupby_sql = f"{parent_sql_query_name}.`{tagname_column}`, {parent_sql_query_name}.`window`.start"

    if fill == True:
        quoted_tag_names = (
            "', '".join([tag.upper() for tag in tag_names])
            if case_insensitivity_tag_search == True
            else "', '".join(tag_names)
        )
        date_fill_query = f"fill_intervals AS (SELECT DISTINCT explode(sequence(from_utc_timestamp(to_timestamp('{start_date}'), '{time_zone}'), from_utc_timestamp(to_timestamp('{end_date}'), '{time_zone}'), INTERVAL '{time_interval_rate} {time_interval_unit}')) AS `{timestamp_column}`, explode(array('{quoted_tag_names}')) AS `{tagname_column}`)"
        from_sql = f"fill_intervals LEFT OUTER JOIN {parent_sql_query_name} ON fill_intervals.`{timestamp_column}` = {parent_sql_query_name}.`window`.start AND fill_intervals.`{tagname_column}` = {parent_sql_query_name}.`{tagname_column}`"
        timestamp_sql = f"fill_intervals.`{timestamp_column}`"
        tagname_sql = f"fill_intervals.`{tagname_column}`"
        groupby_sql = (
            f"fill_intervals.`{tagname_column}`, fill_intervals.`{timestamp_column}`"
        )

    resample_query_sql = f"{sql_query_name} AS (SELECT {tagname_sql}, {timestamp_sql} AS `{timestamp_column}`, {agg_method}({parent_sql_query_name}.`{value_column}`) AS `{value_column}` FROM {from_sql} GROUP BY {groupby_sql}"

    if fill == True:
        resample_query_sql = ", ".join(
            [
                date_fill_query,
                resample_query_sql,
            ]
        )

    if sort == True:
        resample_query_sql = " ".join(
            [
                resample_query_sql,
                f"ORDER BY `{tagname_column}`, `{timestamp_column}`",
            ]
        )

    return resample_query_sql + ")"


def _build_fill_intervals_query(
    sql_query_list,
    sql_query_name,
    timestamp_column,
    tagname_column,
    value_column,
    tag_names,
    start_date,
    end_date,
    time_zone,
    time_interval_rate,
    time_interval_unit,
    case_insensitivity_tag_search,
):
    parent_sql_query_name = sql_query_list[-1]["query_name"]
    quoted_tag_names = (
        "', '".join([tag.upper() for tag in tag_names])
        if case_insensitivity_tag_search == True
        else "', '".join(tag_names)
    )
    intervals_query = f"intervals AS (SELECT DISTINCT explode(sequence(from_utc_timestamp(to_timestamp('{start_date}'), '{time_zone}'), from_utc_timestamp(to_timestamp('{end_date}'), '{time_zone}'), INTERVAL '{time_interval_rate} {time_interval_unit}')) AS `{timestamp_column}`, explode(array('{quoted_tag_names}')) AS `{tagname_column}`), "
    fill_intervals_query = f"{sql_query_name} as (SELECT intervals.`{tagname_column}`, intervals.`{timestamp_column}` as `{timestamp_column}`, raw. `{timestamp_column}` as `Original{timestamp_column}`, raw.`{value_column}`, CASE WHEN raw.`{value_column}` IS NULL THEN NULL ELSE struct(raw.`{timestamp_column}`, raw.`{value_column}`) END AS `{timestamp_column}_{value_column}` "
    from_sql = f"FROM intervals LEFT OUTER JOIN {parent_sql_query_name} ON intervals.`{timestamp_column}` = {parent_sql_query_name}.`window`.start AND intervals.`{tagname_column}` = {parent_sql_query_name}.`{tagname_column}`"

    return intervals_query + fill_intervals_query + from_sql + ")"


def _build_interpolate_intervals_cte(
    timestamp_column,
    tagname_column,
    tag_names,
    start_date,
    end_date,
    time_zone,
    time_interval_rate,
    time_interval_unit,
    case_insensitivity_tag_search,
):
    """Build intervals CTE with time sequence and tag explosion."""
    quoted_tag_names = (
        "', '".join([tag.upper() for tag in tag_names])
        if case_insensitivity_tag_search == True
        else "', '".join(tag_names)
    )
    return f"intervals AS (SELECT DISTINCT explode(sequence(from_utc_timestamp(to_timestamp('{start_date}'), '{time_zone}'), from_utc_timestamp(to_timestamp('{end_date}'), '{time_zone}'), INTERVAL '{time_interval_rate} {time_interval_unit}')) AS `{timestamp_column}`, explode(array('{quoted_tag_names}')) AS `{tagname_column}`)"


def _build_interpolate_fill_intervals_cte(
    timestamp_column,
    tagname_column,
    value_column,
):
    """Build fill_intervals CTE that unions raw data with intervals."""
    return f"fill_intervals AS (SELECT `{timestamp_column}`, `{tagname_column}`, `{value_column}`, 0 AS `SortKey` FROM raw UNION ALL SELECT `{timestamp_column}`, `{tagname_column}`, CAST(NULL AS DOUBLE), 1 AS `SortKey` FROM intervals)"


def _build_interpolate_calculate_cte(
    timestamp_column,
    tagname_column,
    value_column,
):
    """Build interpolate_calculate CTE that applies LAG/LEAD to capture previous/next values."""
    return f"interpolate_calculate AS (SELECT `{timestamp_column}`, `{tagname_column}`, `SortKey`, `{value_column}`, LAG(CASE WHEN `SortKey` = 0 THEN struct(`{timestamp_column}` AS `{timestamp_column}`, `{value_column}` AS `{value_column}`) END) IGNORE NULLS OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}`, `SortKey`) AS `Prev`, LEAD(CASE WHEN `SortKey` = 0 THEN struct(`{timestamp_column}` AS `{timestamp_column}`, `{value_column}` AS `{value_column}`) END) IGNORE NULLS OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}`, `SortKey`) AS `Next` FROM fill_intervals)"


def _build_interpolate_interpolate_cte(
    timestamp_column,
    tagname_column,
    value_column,
    step=None,
    metadata_source=None,
    business_unit=None,
    asset=None,
    data_security_level=None,
    metadata_tagname_column="TagName",
    case_insensitivity_tag_search=False,
):
    """Build interpolate CTE that performs linear interpolation using unix_millis."""
    legacy_sql = f"interpolate AS (SELECT `{timestamp_column}`, `{tagname_column}`, CASE WHEN `Prev` IS NOT NULL AND `Next` IS NOT NULL THEN `Prev`.`{value_column}` + ((`Next`.`{value_column}` - `Prev`.`{value_column}`) * (unix_millis(`{timestamp_column}`) - unix_millis(`Prev`.`{timestamp_column}`)) / (unix_millis(`Next`.`{timestamp_column}`) - unix_millis(`Prev`.`{timestamp_column}`))) WHEN `Prev` IS NOT NULL THEN `Prev`.`{value_column}` ELSE NULL END AS `{value_column}` FROM interpolate_calculate WHERE `SortKey` = 1)"

    if step is None or step == "false":
        return legacy_sql

    previous_value = (
        f"CASE WHEN c.`Prev` IS NOT NULL THEN c.`Prev`.`{value_column}` ELSE NULL END"
    )
    if step == "true":
        return (
            f"interpolate AS (SELECT c.`{timestamp_column}`, c.`{tagname_column}`, "
            f"{previous_value} AS `{value_column}` FROM interpolate_calculate c "
            "WHERE c.`SortKey` = 1)"
        )

    if step != "metadata":
        raise ValueError("step must be one of: true, false, metadata, or null")

    metadata_table = (
        metadata_source
        if metadata_source is not None
        else f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_metadata`"
    )
    tag_join = (
        f"UPPER(c.`{tagname_column}`) = UPPER(m.`{metadata_tagname_column}`)"
        if case_insensitivity_tag_search
        else f"c.`{tagname_column}` = m.`{metadata_tagname_column}`"
    )
    linear_value = (
        f"CASE WHEN c.`Prev` IS NOT NULL AND c.`Next` IS NOT NULL THEN "
        f"c.`Prev`.`{value_column}` + ((c.`Next`.`{value_column}` - c.`Prev`.`{value_column}`) * "
        f"(unix_millis(c.`{timestamp_column}`) - unix_millis(c.`Prev`.`{timestamp_column}`)) / "
        f"(unix_millis(c.`Next`.`{timestamp_column}`) - unix_millis(c.`Prev`.`{timestamp_column}`))) "
        f"WHEN c.`Prev` IS NOT NULL THEN c.`Prev`.`{value_column}` ELSE NULL END"
    )
    return (
        f"interpolate AS (SELECT c.`{timestamp_column}`, c.`{tagname_column}`, "
        f"CASE WHEN IFNULL(m.`Step`, false) THEN {previous_value} ELSE {linear_value} END "
        f"AS `{value_column}` FROM interpolate_calculate c LEFT JOIN {metadata_table} AS m "
        f"ON {tag_join} WHERE c.`SortKey` = 1)"
    )


def _build_interpolate_uom_cte(
    sql_query_name,
    timestamp_column,
    tagname_column,
    value_column,
    metadata_source,
    business_unit,
    asset,
    data_security_level,
    metadata_tagname_column,
    metadata_uom_column,
):
    """Build final uom CTE that joins with metadata for UoM."""
    uom_query_sql = f"{sql_query_name} AS (SELECT i.`{timestamp_column}`, i.`{tagname_column}`, i.`{value_column}`, m.`{metadata_uom_column}` FROM interpolate i LEFT OUTER JOIN"

    if metadata_source:
        uom_query_sql = " ".join([uom_query_sql, f"{metadata_source}"])
    else:
        uom_query_sql = " ".join(
            [
                uom_query_sql,
                f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_metadata`",
            ]
        )

    uom_query_sql = " ".join(
        [
            uom_query_sql,
            f"AS m ON i.`{tagname_column}` = m.`{metadata_tagname_column}`)",
        ]
    )

    return uom_query_sql


def _build_interpolate_query(
    sql_query_list,
    tagname_column,
    timestamp_column,
    value_column,
    tag_names,
    start_date,
    end_date,
    time_zone,
    time_interval_rate,
    time_interval_unit,
    metadata_source,
    business_unit,
    asset,
    data_security_level,
    metadata_tagname_column,
    metadata_uom_column,
    case_insensitivity_tag_search,
    display_uom=False,
    step=None,
):
    """Build the complete interpolate query with all CTEs.

    Returns tuple of (query_sql, final_cte_name):
    - query_sql: The CTE string to be added to sql_query_list
    - final_cte_name: The name of the final CTE ('interpolate' or 'uom')
    """
    # Build individual CTEs using dedicated functions
    intervals_query_sql = _build_interpolate_intervals_cte(
        timestamp_column=timestamp_column,
        tagname_column=tagname_column,
        tag_names=tag_names,
        start_date=start_date,
        end_date=end_date,
        time_zone=time_zone,
        time_interval_rate=time_interval_rate,
        time_interval_unit=time_interval_unit,
        case_insensitivity_tag_search=case_insensitivity_tag_search,
    )

    fill_intervals_query_sql = _build_interpolate_fill_intervals_cte(
        timestamp_column=timestamp_column,
        tagname_column=tagname_column,
        value_column=value_column,
    )

    interpolate_calculate_query_sql = _build_interpolate_calculate_cte(
        timestamp_column=timestamp_column,
        tagname_column=tagname_column,
        value_column=value_column,
    )

    interpolate_query_sql_cte = _build_interpolate_interpolate_cte(
        timestamp_column=timestamp_column,
        tagname_column=tagname_column,
        value_column=value_column,
        step=step,
        metadata_source=metadata_source,
        business_unit=business_unit,
        asset=asset,
        data_security_level=data_security_level,
        metadata_tagname_column=metadata_tagname_column,
        case_insensitivity_tag_search=case_insensitivity_tag_search,
    )

    # Combine CTEs - conditionally include UOM
    cte_list = [
        intervals_query_sql,
        fill_intervals_query_sql,
        interpolate_calculate_query_sql,
        interpolate_query_sql_cte,
    ]

    final_cte_name = "interpolate"

    if display_uom:
        uom_query_sql = _build_interpolate_uom_cte(
            sql_query_name="uom",
            timestamp_column=timestamp_column,
            tagname_column=tagname_column,
            value_column=value_column,
            metadata_source=metadata_source,
            business_unit=business_unit,
            asset=asset,
            data_security_level=data_security_level,
            metadata_tagname_column=metadata_tagname_column,
            metadata_uom_column=metadata_uom_column,
        )
        cte_list.append(uom_query_sql)
        final_cte_name = "uom"

    interpolate_query_sql = ", ".join(cte_list)

    return interpolate_query_sql, final_cte_name


def _build_summary_query(
    sql_query_name,
    timestamp_column,
    tagname_column,
    status_column,
    value_column,
    start_date,
    end_date,
    source=None,
    business_unit=None,
    asset=None,
    data_security_level=None,
    data_type=None,
    tag_names=None,
    include_status=None,
    include_bad_data=None,
    case_insensitivity_tag_search=None,
):

    # Select
    summary_query_sql = f"{sql_query_name} AS (SELECT `{tagname_column}`, "
    summary_query_sql = " ".join(
        [
            summary_query_sql,
            f"count(`{value_column}`) as Count,",
            f"CAST(Avg(`{value_column}`) as decimal(18, 2)) as Avg,",
            f"CAST(Min(`{value_column}`) as decimal(18, 2)) as Min,",
            f"CAST(Max(`{value_column}`) as decimal(18, 2)) as Max,",
            f"CAST(stddev(`{value_column}`) as decimal(18, 2)) as StDev,",
            f"CAST(sum(`{value_column}`) as decimal(18, 2)) as Sum,",
            f"CAST(variance(`{value_column}`) as decimal(18, 2)) as Var FROM",
        ]
    )

    # From
    if source is not None:
        summary_query_sql = " ".join([summary_query_sql, f"`{source.lower()}`"])
    else:
        summary_query_sql = " ".join(
            [
                summary_query_sql,
                f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_events_{data_type.lower()}`",
            ]
        )

    # Where EventTime
    summary_query_sql = " ".join(
        [
            summary_query_sql,
            f"WHERE `{timestamp_column}` BETWEEN to_timestamp('{start_date}') AND to_timestamp('{end_date}') AND",
        ]
    )

    # TagName
    if case_insensitivity_tag_search == True:
        quoted_tag_names = "', '".join([tag.upper() for tag in tag_names])
        summary_query_sql = " ".join(
            [
                summary_query_sql,
                f"UPPER(`{tagname_column}`) IN ('{quoted_tag_names}')",
            ]
        )
    else:
        quoted_tag_names = "', '".join(tag_names)
        summary_query_sql = " ".join(
            [summary_query_sql, f"`{tagname_column}` IN ('{quoted_tag_names}')"]
        )

    # Optional bad data filtering
    if include_status == True and include_bad_data == False:
        summary_query_sql = " ".join(
            [summary_query_sql, f"AND `{status_column}` <> 'Bad'"]
        )

    # Group by
    summary_query_sql = " ".join([summary_query_sql, f"GROUP BY `{tagname_column}`"])
    summary_query_sql += ")"

    return summary_query_sql


def _build_pivot_query(
    sql_query_list,
    sql_query_name,
    tagname_column,
    timestamp_column,
    value_column,
    tag_names,
    is_case_insensitive_tag_search,
    sort=True,
):
    parent_sql_query_name = sql_query_list[-1]["query_name"]

    tag_names_string = (
        ", ".join([f"'{tag.upper()}' AS `{tag}`" for tag in tag_names])
        if is_case_insensitive_tag_search == True
        else ", ".join([f"'{tag}' AS `{tag}`" for tag in tag_names])
    )

    pivot_query_sql = f"{sql_query_name} AS (SELECT * FROM (SELECT `{timestamp_column}`, `{value_column}`,"

    if is_case_insensitive_tag_search == True:
        pivot_query_sql = " ".join(
            [pivot_query_sql, f"UPPER(`{tagname_column}`) AS `{tagname_column}`"]
        )
    else:
        pivot_query_sql = " ".join([pivot_query_sql, f"`{tagname_column}`"])

    pivot_query_sql = " ".join(
        [
            pivot_query_sql,
            f"FROM {parent_sql_query_name}) PIVOT (FIRST(`{value_column}`) FOR `{tagname_column}` IN ({tag_names_string}))",
        ]
    )

    if sort == True:
        pivot_query_sql = " ".join(
            [
                pivot_query_sql,
                f"ORDER BY `{timestamp_column}`",
            ]
        )

    return pivot_query_sql + ")"


def _build_uom_query(
    sql_query_list,
    sql_query_name,
    metadata_source,
    business_unit,
    asset,
    data_security_level,
    tagname_column,
    metadata_tagname_column,
    metadata_uom_column,
):
    parent_sql_query_name = sql_query_list[-1]["query_name"]

    uom_sql_query = f"{sql_query_name} AS (SELECT {parent_sql_query_name}.*, metadata.`{metadata_uom_column}` FROM {parent_sql_query_name} LEFT OUTER JOIN"

    if metadata_source:
        uom_sql_query = " ".join([uom_sql_query, f"{metadata_source}"])
    else:
        uom_sql_query = " ".join(
            [
                uom_sql_query,
                f"`{business_unit.lower()}`.`sensors`.`{asset.lower()}_{data_security_level.lower()}_metadata`",
            ]
        )

    uom_sql_query = " ".join(
        [
            uom_sql_query,
            f"AS metadata ON {parent_sql_query_name}.`{tagname_column}` = metadata.`{metadata_tagname_column}`",
        ]
    )

    return uom_sql_query + ")"


def _build_output_query(
    sql_query_list,
    to_json,
    limit,
    offset,
    columns=None,
    order_by_clause=None,
    additional_select_columns=None,
    additional_json_field=None,
):
    parent_sql_query_name = sql_query_list[-1]["query_name"]

    output_sql_query = f"SELECT"

    if to_json == True:
        json_struct = "struct(*)"
        if additional_json_field is not None:
            field_name, field_expression = additional_json_field
            json_struct = (
                f"named_struct('data', struct(*), '{field_name}', {field_expression})"
            )
        output_sql_query = " ".join(
            [
                output_sql_query,
                f"to_json({json_struct}, map('timestampFormat', "
                "'yyyy-MM-dd\\'T\\'HH:mm:ss.SSSSSSSSSXXX'"
                ")) AS Value",
            ]
        )
    elif columns is not None:
        output_sql_query = " ".join([output_sql_query, ", ".join(columns)])
    else:
        output_sql_query = " ".join([output_sql_query, "*"])

    if additional_select_columns and to_json != True:
        output_sql_query += ", " + ", ".join(additional_select_columns)

    output_sql_query = " ".join([output_sql_query, f"FROM {parent_sql_query_name}"])

    if order_by_clause is not None:
        output_sql_query = " ".join([output_sql_query, order_by_clause])

    if limit is not None:
        output_sql_query = " ".join([output_sql_query, f"LIMIT {limit}"])

    if offset is not None:
        output_sql_query = " ".join([output_sql_query, f"OFFSET {offset}"])

    return output_sql_query


def _raw_query(parameters_dict: dict) -> str:

    sql_query_list = []

    raw_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "data_type": parameters_dict.get("data_type"),
        "start_date": parameters_dict["start_date"],
        "end_date": parameters_dict["end_date"],
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "include_bad_data": parameters_dict["include_bad_data"],
        "sort": parameters_dict.get("sort", True),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "display_uom": parameters_dict.get("display_uom", False),
        "time_zone": parameters_dict["time_zone"],
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "timestamp_column": parameters_dict.get("timestamp_column", "EventTime"),
        "include_status": (
            False
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else True
        ),
        "status_column": (
            "Status"
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else parameters_dict.get("status_column", "Status")
        ),
        "value_column": parameters_dict.get("value_column", "Value"),
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json": parameters_dict.get("to_json", False),
    }

    raw_query = _build_raw_query(
        sql_query_name="raw",
        timestamp_column=raw_parameters["timestamp_column"],
        tagname_column=raw_parameters["tagname_column"],
        status_column=raw_parameters["status_column"],
        value_column=raw_parameters["value_column"],
        start_date=raw_parameters["start_date"],
        end_date=raw_parameters["end_date"],
        time_zone=raw_parameters["time_zone"],
        deduplicate=True,
        source=raw_parameters["source"],
        business_unit=raw_parameters["business_unit"],
        asset=raw_parameters["asset"],
        data_security_level=raw_parameters["data_security_level"],
        data_type=raw_parameters["data_type"],
        tag_names=raw_parameters["tag_names"],
        include_status=raw_parameters["include_status"],
        case_insensitivity_tag_search=raw_parameters["case_insensitivity_tag_search"],
        sort=raw_parameters["sort"],
        include_bad_data=raw_parameters["include_bad_data"],
    )

    sql_query_list.append({"query_name": "raw", "sql_query": raw_query})

    if raw_parameters["display_uom"] == True:
        uom_query = _build_uom_query(
            sql_query_list=sql_query_list,
            sql_query_name="uom",
            metadata_source=raw_parameters["metadata_source"],
            business_unit=raw_parameters["business_unit"],
            asset=raw_parameters["asset"],
            data_security_level=raw_parameters["data_security_level"],
            tagname_column=raw_parameters["tagname_column"],
            metadata_tagname_column=raw_parameters["metadata_tagname_column"],
            metadata_uom_column=raw_parameters["metadata_uom_column"],
        )

        sql_query_list.append({"query_name": "uom", "sql_query": uom_query})

    output_query = _build_output_query(
        sql_query_list=sql_query_list,
        to_json=raw_parameters["to_json"],
        limit=raw_parameters["limit"],
        offset=raw_parameters["offset"],
    )

    sql_query_list.append({"query_name": "output", "sql_query": output_query})

    sql_query = _build_sql_cte_statement(sql_query_list)

    return sql_query


def _sql_query(parameters_dict: dict) -> str:
    sql_query = (
        "{% if to_json is defined and to_json == true %}"
        'SELECT to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value FROM ('
        "{% endif %}"
        "{{ sql_statement }} "
        "{% if limit is defined and limit is not none %}"
        "LIMIT {{ limit }} "
        "{% endif %}"
        "{% if offset is defined and offset is not none %}"
        "OFFSET {{ offset }} "
        "{% endif %}"
        "{% if to_json is defined and to_json == true %}"
        ")"
        "{% endif %}"
    )

    sql_parameters = {
        "sql_statement": parameters_dict.get("sql_statement"),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "to_json": parameters_dict.get("to_json", False),
    }

    sql_template = Template(sql_query)
    return sql_template.render(sql_parameters)


def _sample_query_parameters(parameters_dict: dict) -> dict:
    sample_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "data_type": parameters_dict.get("data_type"),
        "start_date": parameters_dict["start_date"],
        "end_date": parameters_dict["end_date"],
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "include_bad_data": parameters_dict["include_bad_data"],
        "time_interval_rate": parameters_dict["time_interval_rate"],
        "time_interval_unit": parameters_dict["time_interval_unit"],
        "step": parameters_dict.get("step"),
        "window_length": parameters_dict.get("window_length", 7),
        "window_length_was_provided": parameters_dict.get(
            "window_length_was_provided", "window_length" in parameters_dict
        ),
        "agg_method": parameters_dict.get("agg_method", None),
        "fill": parameters_dict.get("fill", False),
        "time_zone": parameters_dict["time_zone"],
        "pivot": parameters_dict.get("pivot", None),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "is_resample": True,
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "timestamp_column": parameters_dict.get("timestamp_column", "EventTime"),
        "include_status": (
            False
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else True
        ),
        "status_column": (
            "Status"
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else parameters_dict.get("status_column", "Status")
        ),
        "value_column": parameters_dict.get("value_column", "Value"),
        "range_join_seconds": parameters_dict["range_join_seconds"],
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "display_uom": parameters_dict.get("display_uom", False),
        "sort": parameters_dict.get("sort", True),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json_resample": parameters_dict.get("to_json", False),
    }
    return sample_parameters


def _sample_query(parameters_dict: dict) -> str:

    sample_parameters = _sample_query_parameters(parameters_dict)

    sql_query_list = []

    raw_query = _build_raw_query(
        sql_query_name="raw",
        timestamp_column=sample_parameters["timestamp_column"],
        tagname_column=sample_parameters["tagname_column"],
        status_column=sample_parameters["status_column"],
        value_column=sample_parameters["value_column"],
        start_date=sample_parameters["start_date"],
        end_date=sample_parameters["end_date"],
        time_interval_rate=sample_parameters["time_interval_rate"],
        time_interval_unit=sample_parameters["time_interval_unit"],
        agg_method=sample_parameters["agg_method"],
        time_zone=sample_parameters["time_zone"],
        source=sample_parameters["source"],
        business_unit=sample_parameters["business_unit"],
        asset=sample_parameters["asset"],
        data_security_level=sample_parameters["data_security_level"],
        data_type=sample_parameters["data_type"],
        tag_names=sample_parameters["tag_names"],
        include_status=sample_parameters["include_status"],
        case_insensitivity_tag_search=sample_parameters[
            "case_insensitivity_tag_search"
        ],
        sort=False,
    )

    sql_query_list.append({"query_name": "raw", "sql_query": raw_query})

    resample_query = _build_resample_query(
        sql_query_list=sql_query_list,
        sql_query_name="resample",
        timestamp_column=sample_parameters["timestamp_column"],
        tagname_column=sample_parameters["tagname_column"],
        value_column=sample_parameters["value_column"],
        tag_names=sample_parameters["tag_names"],
        start_date=sample_parameters["start_date"],
        end_date=sample_parameters["end_date"],
        time_zone=sample_parameters["time_zone"],
        time_interval_rate=sample_parameters["time_interval_rate"],
        time_interval_unit=sample_parameters["time_interval_unit"],
        agg_method=sample_parameters["agg_method"],
        case_insensitivity_tag_search=sample_parameters[
            "case_insensitivity_tag_search"
        ],
        fill=sample_parameters["fill"],
        sort=(
            sample_parameters["sort"] if sample_parameters["pivot"] == False else False
        ),
    )

    sql_query_list.append({"query_name": "resample", "sql_query": resample_query})

    if sample_parameters["pivot"] == True:
        pivot_query = _build_pivot_query(
            sql_query_list=sql_query_list,
            sql_query_name="pivot",
            tagname_column=sample_parameters["tagname_column"],
            timestamp_column=sample_parameters["timestamp_column"],
            value_column=sample_parameters["value_column"],
            tag_names=sample_parameters["tag_names"],
            is_case_insensitive_tag_search=sample_parameters[
                "case_insensitivity_tag_search"
            ],
            sort=sample_parameters["sort"],
        )

        sql_query_list.append({"query_name": "pivot", "sql_query": pivot_query})

    if sample_parameters["display_uom"] == True:
        uom_query = _build_uom_query(
            sql_query_list=sql_query_list,
            sql_query_name="uom",
            metadata_source=sample_parameters["metadata_source"],
            business_unit=sample_parameters["business_unit"],
            asset=sample_parameters["asset"],
            data_security_level=sample_parameters["data_security_level"],
            tagname_column=sample_parameters["tagname_column"],
            metadata_tagname_column=sample_parameters["metadata_tagname_column"],
            metadata_uom_column=sample_parameters["metadata_uom_column"],
        )

        sql_query_list.append({"query_name": "uom", "sql_query": uom_query})

    output_query = _build_output_query(
        sql_query_list=sql_query_list,
        to_json=sample_parameters["to_json_resample"],
        limit=sample_parameters["limit"],
        offset=sample_parameters["offset"],
    )

    sql_query_list.append({"query_name": "output", "sql_query": output_query})

    sql_query = _build_sql_cte_statement(sql_query_list)

    return sql_query


def _build_time_interval_array(
    sql_query_name,
    timestamp_column,
    start_date,
    end_date,
    time_zone,
    time_interval_rate,
    time_interval_unit,
):
    """Build time interval array for windowing operations."""
    time_interval_array_query = f"{sql_query_name} AS (SELECT explode(sequence(from_utc_timestamp(to_timestamp('{start_date}'), '{time_zone}'), from_utc_timestamp(to_timestamp('{end_date}'), '{time_zone}'), INTERVAL '{time_interval_rate} {time_interval_unit}')) AS timestamp_array)"
    return time_interval_array_query


def _build_window_buckets(
    sql_query_list,
    sql_query_name,
    timestamp_column,
    time_interval_rate,
    time_interval_unit,
):
    """Build window buckets for time-based aggregations."""
    parent_sql_query_name = sql_query_list[-1]["query_name"]
    window_buckets_query = f"{sql_query_name} AS (SELECT timestamp_array AS window_start, timestampadd({time_interval_unit}, {time_interval_rate}, timestamp_array) AS window_end FROM {parent_sql_query_name})"
    return window_buckets_query


def _build_plot_aggregations(
    sql_query_list,
    sql_query_name,
    timestamp_column,
    tagname_column,
    value_column,
    status_column,
    range_join_seconds,
):
    """Build plot aggregations with OHLC (open, high, low, close) calculations."""
    parent_sql_query_name = sql_query_list[-1]["query_name"]
    raw_events_name = next(
        (
            query["query_name"]
            for query in sql_query_list
            if query["query_name"] == "raw_events"
        ),
        "raw_events",
    )

    plot_aggregations_query = f"{sql_query_name} AS (SELECT /*+ RANGE_JOIN(d, {range_join_seconds}) */ d.window_start, d.window_end, e.`{tagname_column}`, min(CASE WHEN `{status_column}` = 'Bad' THEN null ELSE struct(e.`{value_column}`, e.`{timestamp_column}`) END) OVER (PARTITION BY e.`{tagname_column}`, d.window_start ORDER BY e.`{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS `min_{value_column}`, max(CASE WHEN `{status_column}` = 'Bad' THEN null ELSE struct(e.`{value_column}`, e.`{timestamp_column}`) END) OVER (PARTITION BY e.`{tagname_column}`, d.window_start ORDER BY e.`{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS `max_{value_column}`, first(CASE WHEN `{status_column}` = 'Bad' THEN null ELSE struct(e.`{value_column}`, e.`{timestamp_column}`) END, True) OVER (PARTITION BY e.`{tagname_column}`, d.window_start ORDER BY e.`{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS `first_{value_column}`, last(CASE WHEN `{status_column}` = 'Bad' THEN null ELSE struct(e.`{value_column}`, e.`{timestamp_column}`) END, True) OVER (PARTITION BY e.`{tagname_column}`, d.window_start ORDER BY e.`{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS `last_{value_column}`, first(CASE WHEN `{status_column}` = 'Bad' THEN struct(e.`{value_column}`, e.`{timestamp_column}`) ELSE null END, True) OVER (PARTITION BY e.`{tagname_column}`, d.window_start ORDER BY e.`{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS `excp_{value_column}` FROM {parent_sql_query_name} d INNER JOIN {raw_events_name} e ON d.window_start <= e.`{timestamp_column}` AND d.window_end > e.`{timestamp_column}`)"
    return plot_aggregations_query


def _build_plot_deduplication(
    sql_query_list,
    sql_query_name,
    timestamp_column,
    tagname_column,
    value_column,
):
    """Build deduplication step for plot aggregations."""
    parent_sql_query_name = sql_query_list[-1]["query_name"]
    deduplication_query = f"{sql_query_name} AS (SELECT window_start AS `{timestamp_column}`, `{tagname_column}`, `min_{value_column}` as `Min`, `max_{value_column}` as `Max`, `first_{value_column}` as `First`, `last_{value_column}` as `Last`, `excp_{value_column}` as `Exception` FROM {parent_sql_query_name} GROUP BY window_start, `{tagname_column}`, `min_{value_column}`, `max_{value_column}`, `first_{value_column}`, `last_{value_column}`, `excp_{value_column}`)"
    return deduplication_query


def _build_unpivot_projection(
    sql_query_list,
    sql_query_name,
    timestamp_column,
    tagname_column,
    value_column,
    sort=True,
):
    """Build unpivot projection to transform aggregated values into rows."""
    parent_sql_query_name = sql_query_list[-1]["query_name"]

    unpivot_query = f"{sql_query_name} AS (SELECT distinct Values.{timestamp_column}, `{tagname_column}`, Values.{value_column} FROM (SELECT * FROM {parent_sql_query_name} UNPIVOT (`Values` for `Aggregation` IN (`Min`, `Max`, `First`, `Last`, `Exception`)))"

    if sort:
        unpivot_query = " ".join(
            [unpivot_query, f"ORDER BY `{tagname_column}`, `{timestamp_column}`"]
        )

    return unpivot_query + ")"


def _plot_query_parameters(parameters_dict: dict) -> dict:
    """Extract and validate parameters for plot query."""
    plot_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "data_type": parameters_dict.get("data_type"),
        "start_date": parameters_dict["start_date"],
        "end_date": parameters_dict["end_date"],
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "include_bad_data": True,
        "time_interval_rate": parameters_dict["time_interval_rate"],
        "time_interval_unit": parameters_dict["time_interval_unit"],
        "time_zone": parameters_dict["time_zone"],
        "pivot": parameters_dict.get("pivot", None),
        "display_uom": parameters_dict.get("display_uom", False),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "timestamp_column": parameters_dict.get("timestamp_column", "EventTime"),
        "include_status": (
            False
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else True
        ),
        "status_column": (
            "Status"
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else parameters_dict.get("status_column", "Status")
        ),
        "value_column": parameters_dict.get("value_column", "Value"),
        "range_join_seconds": parameters_dict["range_join_seconds"],
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json": parameters_dict.get("to_json", False),
        "sort": parameters_dict.get("sort", True),
    }
    return plot_parameters


def _interpolation_query(parameters_dict: dict) -> str:

    interpolate_parameters = _sample_query_parameters(parameters_dict)
    step = interpolate_parameters["step"]
    if isinstance(step, str) and step.lower() == "null":
        step = None
    window_length_was_provided = interpolate_parameters["window_length_was_provided"]
    adaptive_search = step in ("false", "metadata") and not window_length_was_provided
    linear_window_length = parameters_dict.get(
        "_linear_window_length",
        7 if adaptive_search else interpolate_parameters["window_length"],
    )
    interpolate_parameters["step"] = step
    interpolate_parameters["adaptive_search"] = adaptive_search
    if not 0 <= interpolate_parameters["window_length"] <= 366:
        raise ValueError("window_length must be between 0 and 366 days")

    sql_query_list = []

    if step in ("false", "metadata"):
        raw_query = _build_linear_interpolate_raw_ctes(
            timestamp_column=interpolate_parameters["timestamp_column"],
            tagname_column=interpolate_parameters["tagname_column"],
            status_column=interpolate_parameters["status_column"],
            value_column=interpolate_parameters["value_column"],
            start_date=interpolate_parameters["start_date"],
            end_date=interpolate_parameters["end_date"],
            time_zone=interpolate_parameters.get("time_zone", "+0000"),
            time_interval_unit=interpolate_parameters["time_interval_unit"],
            source=interpolate_parameters["source"],
            business_unit=interpolate_parameters["business_unit"],
            asset=interpolate_parameters["asset"],
            data_security_level=interpolate_parameters["data_security_level"],
            data_type=interpolate_parameters["data_type"],
            tag_names=interpolate_parameters["tag_names"],
            include_status=interpolate_parameters["include_status"],
            include_bad_data=interpolate_parameters["include_bad_data"],
            case_insensitivity_tag_search=interpolate_parameters[
                "case_insensitivity_tag_search"
            ],
            window_length=linear_window_length,
            step=step,
            metadata_source=interpolate_parameters["metadata_source"],
            metadata_tagname_column=interpolate_parameters["metadata_tagname_column"],
            adaptive_search=adaptive_search,
        )
    else:
        raw_query = _build_raw_query_for_interpolate(
            sql_query_name="raw",
            timestamp_column=interpolate_parameters["timestamp_column"],
            tagname_column=interpolate_parameters["tagname_column"],
            status_column=interpolate_parameters["status_column"],
            value_column=interpolate_parameters["value_column"],
            start_date=interpolate_parameters["start_date"],
            end_date=interpolate_parameters["end_date"],
            time_zone=interpolate_parameters.get("time_zone", "+0000"),
            time_interval_unit=interpolate_parameters["time_interval_unit"],
            deduplicate=True,
            source=interpolate_parameters["source"],
            business_unit=interpolate_parameters["business_unit"],
            asset=interpolate_parameters["asset"],
            data_security_level=interpolate_parameters["data_security_level"],
            data_type=interpolate_parameters["data_type"],
            tag_names=interpolate_parameters["tag_names"],
            include_status=interpolate_parameters["include_status"],
            include_bad_data=interpolate_parameters["include_bad_data"],
            case_insensitivity_tag_search=interpolate_parameters[
                "case_insensitivity_tag_search"
            ],
            sort=False,
        )

    sql_query_list.append({"query_name": "raw", "sql_query": raw_query})

    interpolate_query, final_cte_name = _build_interpolate_query(
        sql_query_list=sql_query_list,
        tagname_column=interpolate_parameters["tagname_column"],
        timestamp_column=interpolate_parameters["timestamp_column"],
        value_column=interpolate_parameters["value_column"],
        tag_names=interpolate_parameters["tag_names"],
        start_date=interpolate_parameters["start_date"],
        end_date=interpolate_parameters["end_date"],
        time_zone=interpolate_parameters["time_zone"],
        time_interval_rate=interpolate_parameters["time_interval_rate"],
        time_interval_unit=interpolate_parameters["time_interval_unit"],
        metadata_source=interpolate_parameters["metadata_source"],
        business_unit=interpolate_parameters["business_unit"],
        asset=interpolate_parameters["asset"],
        data_security_level=interpolate_parameters["data_security_level"],
        metadata_tagname_column=interpolate_parameters["metadata_tagname_column"],
        metadata_uom_column=interpolate_parameters["metadata_uom_column"],
        case_insensitivity_tag_search=interpolate_parameters[
            "case_insensitivity_tag_search"
        ],
        display_uom=interpolate_parameters["display_uom"],
        step=interpolate_parameters["step"],
    )

    sql_query_list.append(
        {"query_name": final_cte_name, "sql_query": interpolate_query}
    )

    if interpolate_parameters["pivot"] == True:
        pivot_query = _build_pivot_query(
            sql_query_list=sql_query_list,
            sql_query_name="pivot",
            tagname_column=interpolate_parameters["tagname_column"],
            timestamp_column=interpolate_parameters["timestamp_column"],
            value_column=interpolate_parameters["value_column"],
            tag_names=interpolate_parameters["tag_names"],
            is_case_insensitive_tag_search=interpolate_parameters[
                "case_insensitivity_tag_search"
            ],
            sort=interpolate_parameters["sort"],
        )

        sql_query_list.append({"query_name": "pivot", "sql_query": pivot_query})

    # Build order by clause if needed
    order_by_clause = None
    if interpolate_parameters["sort"] and interpolate_parameters["pivot"] == False:
        order_by_clause = f"ORDER BY `{interpolate_parameters['tagname_column']}`, `{interpolate_parameters['timestamp_column']}`"

    # Build columns list for explicit selection only when final CTE is interpolate
    # (not uom or pivot, which already have their specific columns)
    columns = None
    if (
        final_cte_name == "interpolate"
        and interpolate_parameters["display_uom"] == False
        and interpolate_parameters["pivot"] == False
    ):
        columns = [
            f"`{interpolate_parameters['timestamp_column']}`",
            f"`{interpolate_parameters['tagname_column']}`",
            f"`{interpolate_parameters['value_column']}`",
        ]

    output_query = _build_output_query(
        sql_query_list=sql_query_list,
        to_json=interpolate_parameters["to_json_resample"],
        limit=interpolate_parameters["limit"],
        offset=interpolate_parameters["offset"],
        columns=columns,
        order_by_clause=order_by_clause,
        additional_select_columns=(
            [
                "(SELECT COALESCE(MAX(BoundarySearchIncomplete), 0) FROM boundary_status) AS _InterpolateBoundarySearchIncomplete"
            ]
            if adaptive_search and not interpolate_parameters["to_json_resample"]
            else None
        ),
        additional_json_field=(
            (
                "_InterpolateBoundarySearchIncomplete",
                "(SELECT COALESCE(MAX(BoundarySearchIncomplete), 0) FROM boundary_status)",
            )
            if adaptive_search and interpolate_parameters["to_json_resample"]
            else None
        ),
    )

    sql_query_list.append({"query_name": "output", "sql_query": output_query})

    sql_query = _build_sql_cte_statement(sql_query_list)

    return sql_query


def _plot_query(parameters_dict: dict) -> str:

    plot_parameters = _plot_query_parameters(parameters_dict)

    sql_query_list = []

    # Build raw events query
    raw_query = _build_raw_query(
        sql_query_name="raw_events",
        timestamp_column=plot_parameters["timestamp_column"],
        tagname_column=plot_parameters["tagname_column"],
        status_column=plot_parameters["status_column"],
        value_column=plot_parameters["value_column"],
        start_date=plot_parameters["start_date"],
        end_date=plot_parameters["end_date"],
        time_zone=plot_parameters["time_zone"],
        deduplicate=True,
        source=plot_parameters["source"],
        business_unit=plot_parameters["business_unit"],
        asset=plot_parameters["asset"],
        data_security_level=plot_parameters["data_security_level"],
        data_type=plot_parameters["data_type"],
        tag_names=plot_parameters["tag_names"],
        include_status=plot_parameters["include_status"],
        include_bad_data=plot_parameters["include_bad_data"],
        case_insensitivity_tag_search=plot_parameters["case_insensitivity_tag_search"],
        sort=False,
    )

    sql_query_list.append({"query_name": "raw_events", "sql_query": raw_query})

    # Build time interval array
    time_interval_query = _build_time_interval_array(
        sql_query_name="date_array",
        timestamp_column=plot_parameters["timestamp_column"],
        start_date=plot_parameters["start_date"],
        end_date=plot_parameters["end_date"],
        time_zone=plot_parameters["time_zone"],
        time_interval_rate=plot_parameters["time_interval_rate"],
        time_interval_unit=plot_parameters["time_interval_unit"],
    )

    sql_query_list.append(
        {"query_name": "date_array", "sql_query": time_interval_query}
    )

    # Build window buckets
    window_buckets_query = _build_window_buckets(
        sql_query_list=sql_query_list,
        sql_query_name="window_buckets",
        timestamp_column=plot_parameters["timestamp_column"],
        time_interval_rate=plot_parameters["time_interval_rate"],
        time_interval_unit=plot_parameters["time_interval_unit"],
    )

    sql_query_list.append(
        {"query_name": "window_buckets", "sql_query": window_buckets_query}
    )

    # Build plot aggregations
    plot_aggregations_query = _build_plot_aggregations(
        sql_query_list=sql_query_list,
        sql_query_name="plot",
        timestamp_column=plot_parameters["timestamp_column"],
        tagname_column=plot_parameters["tagname_column"],
        value_column=plot_parameters["value_column"],
        status_column=plot_parameters["status_column"],
        range_join_seconds=plot_parameters["range_join_seconds"],
    )

    sql_query_list.append({"query_name": "plot", "sql_query": plot_aggregations_query})

    # Build deduplication
    deduplication_query = _build_plot_deduplication(
        sql_query_list=sql_query_list,
        sql_query_name="deduplicate",
        timestamp_column=plot_parameters["timestamp_column"],
        tagname_column=plot_parameters["tagname_column"],
        value_column=plot_parameters["value_column"],
    )

    sql_query_list.append(
        {"query_name": "deduplicate", "sql_query": deduplication_query}
    )

    # Build unpivot projection
    unpivot_query = _build_unpivot_projection(
        sql_query_list=sql_query_list,
        sql_query_name="project",
        timestamp_column=plot_parameters["timestamp_column"],
        tagname_column=plot_parameters["tagname_column"],
        value_column=plot_parameters["value_column"],
        sort=(plot_parameters["sort"] if plot_parameters["pivot"] == False else False),
    )

    sql_query_list.append({"query_name": "project", "sql_query": unpivot_query})

    # Add pivot if requested
    if plot_parameters["pivot"] == True:
        pivot_query = _build_pivot_query(
            sql_query_list=sql_query_list,
            sql_query_name="pivot",
            tagname_column=plot_parameters["tagname_column"],
            timestamp_column=plot_parameters["timestamp_column"],
            value_column=plot_parameters["value_column"],
            tag_names=plot_parameters["tag_names"],
            is_case_insensitive_tag_search=plot_parameters[
                "case_insensitivity_tag_search"
            ],
            sort=True,
        )

        sql_query_list.append({"query_name": "pivot", "sql_query": pivot_query})

    # Add UOM if requested
    if plot_parameters["display_uom"] == True:
        uom_query = _build_uom_query(
            sql_query_list=sql_query_list,
            sql_query_name="uom",
            metadata_source=plot_parameters["metadata_source"],
            business_unit=plot_parameters["business_unit"],
            asset=plot_parameters["asset"],
            data_security_level=plot_parameters["data_security_level"],
            tagname_column=plot_parameters["tagname_column"],
            metadata_tagname_column=plot_parameters["metadata_tagname_column"],
            metadata_uom_column=plot_parameters["metadata_uom_column"],
        )

        sql_query_list.append({"query_name": "uom", "sql_query": uom_query})

    # Build output query
    output_query = _build_output_query(
        sql_query_list=sql_query_list,
        to_json=plot_parameters["to_json"],
        limit=plot_parameters["limit"],
        offset=plot_parameters["offset"],
    )

    sql_query_list.append({"query_name": "output", "sql_query": output_query})

    # Build final SQL
    sql_query = _build_sql_cte_statement(sql_query_list)

    return sql_query


def _interpolation_at_time(parameters_dict: dict) -> str:
    timestamps_deduplicated = list(
        dict.fromkeys(parameters_dict["timestamps"])
    )  # remove potential duplicates in tags
    parameters_dict["timestamps"] = timestamps_deduplicated.copy()
    parameters_dict["min_timestamp"] = min(timestamps_deduplicated)
    parameters_dict["max_timestamp"] = max(timestamps_deduplicated)

    interpolate_at_time_query = (
        'WITH raw_events AS (SELECT DISTINCT from_utc_timestamp(date_trunc("millisecond",`{{ timestamp_column }}`), "{{ time_zone }}") AS `{{ timestamp_column }}`, `{{ tagname_column }}`, {% if include_status is defined and include_status == true %} `{{ status_column }}`, {% else %} \'Good\' AS `Status`, {% endif %} `{{ value_column }}` FROM '
        "{% if source is defined and source is not none %}"
        "`{{ source|lower }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_events_{{ data_type|lower }}` "
        "{% endif %}"
        "WHERE to_date(`{{ timestamp_column }}`) BETWEEN "
        "{% if timestamps is defined %} "
        'date_sub(to_date(to_timestamp("{{ min_timestamp }}")), {{ window_length }}) AND date_add(to_date(to_timestamp("{{ max_timestamp }}")), {{ window_length}}) '
        "{% endif %} "
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        "AND UPPER(`{{ tagname_column }}`) IN ('{{ tag_names | join('\\', \\'') | upper }}')"
        "{% else %}"
        "AND `{{ tagname_column }}` IN ('{{ tag_names | join('\\', \\'') }}')"
        "{% endif %} "
        "{% if include_status is defined and include_status == true and include_bad_data is defined and include_bad_data == false %} AND `{{ status_column }}` <> 'Bad' {% endif %}) "
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        ", date_array AS (SELECT DISTINCT explode(array("
        "{% else %}"
        ", date_array AS (SELECT explode(array( "
        "{% endif %} "
        "{% for timestamp in timestamps -%} "
        'from_utc_timestamp(to_timestamp("{{timestamp}}"), "{{time_zone}}") '
        "{% if not loop.last %} , {% endif %} {% endfor %} )) AS `{{ timestamp_column }}`, "
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        "explode(array(`{{ tagname_column }}`)) AS `{{ tagname_column }}` FROM raw_events)"
        "{% else %}"
        "explode(array('{{ tag_names | join('\\', \\'') }}')) AS `{{ tagname_column }}`) "
        "{% endif %} "
        ", interpolation_events AS (SELECT coalesce(a.`{{ tagname_column }}`, b.`{{ tagname_column }}`) AS `{{ tagname_column }}`, coalesce(a.`{{ timestamp_column }}`, b.`{{ timestamp_column }}`) AS `{{ timestamp_column }}`, a.`{{ timestamp_column }}` AS `Requested_{{ timestamp_column }}`, b.`{{ timestamp_column }}` AS `Found_{{ timestamp_column }}`, b.`{{ status_column }}`, b.`{{ value_column }}` FROM date_array a FULL OUTER JOIN  raw_events b ON a.`{{ timestamp_column }}` = b.`{{ timestamp_column }}` AND a.`{{ tagname_column }}` = b.`{{ tagname_column }}`) "
        ", interpolation_calculations AS (SELECT *, lag(`Found_{{ timestamp_column }}`) IGNORE NULLS OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}`) AS `Previous_{{ timestamp_column }}`, lag(`{{ value_column }}`) IGNORE NULLS OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}`) AS `Previous_{{ value_column }}`, lead(`Found_{{ timestamp_column }}`) IGNORE NULLS OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}`) AS `Next_{{ timestamp_column }}`, lead(`{{ value_column }}`) IGNORE NULLS OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}`) AS `Next_{{ value_column }}`, "
        "CASE WHEN `Requested_{{ timestamp_column }}` = `Found_{{ timestamp_column }}` THEN `{{ value_column }}` WHEN `Next_{{ timestamp_column }}` IS NULL THEN `Previous_{{ value_column }}` WHEN `Previous_{{ timestamp_column }}` IS NULL AND `Next_{{ timestamp_column }}` IS NULL THEN NULL "
        "ELSE `Previous_{{ value_column }}` + ((`Next_{{ value_column }}` - `Previous_{{ value_column }}`) * ((unix_timestamp(`{{ timestamp_column }}`) - unix_timestamp(`Previous_{{ timestamp_column }}`)) / (unix_timestamp(`Next_{{ timestamp_column }}`) - unix_timestamp(`Previous_{{ timestamp_column }}`)))) END AS `Interpolated_{{ value_column }}` FROM interpolation_events) "
        ",project AS (SELECT `{{ tagname_column }}`, `{{ timestamp_column }}`, `Interpolated_{{ value_column }}` AS `{{ value_column }}` FROM interpolation_calculations WHERE `{{ timestamp_column }}` IN ( "
        "{% for timestamp in timestamps -%} "
        'from_utc_timestamp(to_timestamp("{{timestamp}}"), "{{time_zone}}") '
        "{% if not loop.last %} , {% endif %} {% endfor %}) "
        ") "
        "{% if pivot is defined and pivot == true %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, UPPER(`{{ tagname_column }}`) AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
        "{% for i in range(tag_names | length) %}"
        "'{{ tag_names[i] | upper }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
        "{% endfor %}"
        "{% else %}"
        ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, `{{ tagname_column }}` AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
        "{% for i in range(tag_names | length) %}"
        "'{{ tag_names[i] }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
        "{% endfor %}"
        "{% endif %}"
        '))) SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM pivot ORDER BY `{{ timestamp_column }}` '
        "{% else %}"
        "{% if display_uom is defined and display_uom == true %}"
        'SELECT {% if to_json is defined and to_json == true %}to_json(struct(p.`EventTime`, p.`TagName`, p.`Value`, m.`UoM`), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}p.`EventTime`, p.`TagName`, p.`Value`, m.`UoM`{% endif %} FROM project p '
        "LEFT OUTER JOIN "
        "{% if metadata_source is defined and metadata_source is not none %}"
        "{{ metadata_source|lower }} m ON p.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` m ON p.`{{ tagname_column }}` = m.`{{ tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
        "{% endif %}"
        "{% else%}"
        'SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM project ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` '
        "{% endif %}"
        "{% endif %}"
        "{% if limit is defined and limit is not none %}"
        "LIMIT {{ limit }} "
        "{% endif %}"
        "{% if offset is defined and offset is not none %}"
        "OFFSET {{ offset }} "
        "{% endif %}"
    )

    interpolation_at_time_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "data_type": parameters_dict.get("data_type"),
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "timestamps": parameters_dict["timestamps"],
        "include_bad_data": parameters_dict["include_bad_data"],
        "time_zone": parameters_dict["time_zone"],
        "min_timestamp": parameters_dict["min_timestamp"],
        "max_timestamp": parameters_dict["max_timestamp"],
        "window_length": parameters_dict["window_length"],
        "pivot": parameters_dict.get("pivot", None),
        "display_uom": parameters_dict.get("display_uom", False),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "timestamp_column": parameters_dict.get("timestamp_column", "EventTime"),
        "include_status": (
            False
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else True
        ),
        "status_column": (
            "Status"
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else parameters_dict.get("status_column", "Status")
        ),
        "value_column": parameters_dict.get("value_column", "Value"),
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json": parameters_dict.get("to_json", False),
    }
    sql_template = Template(interpolate_at_time_query)
    return sql_template.render(interpolation_at_time_parameters)


def _metadata_query(parameters_dict: dict) -> str:
    metadata_query = (
        'SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM '
        "{% if source is defined and source is not none %}"
        "`{{ source|lower }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` "
        "{% endif %}"
        "{% if tag_names is defined and tag_names|length > 0 %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        " WHERE UPPER(`{{ tagname_column }}`) IN ('{{ tag_names | join('\\', \\'') | upper }}') "
        "{% else %}"
        " WHERE `{{ tagname_column }}` IN ('{{ tag_names | join('\\', \\'') }}') "
        "{% endif %}"
        "{% endif %}"
        "ORDER BY `{{ tagname_column }}` "
        "{% if limit is defined and limit is not none %}"
        "LIMIT {{ limit }} "
        "{% endif %}"
        "{% if offset is defined and offset is not none %}"
        "OFFSET {{ offset }} "
        "{% endif %}"
    )

    metadata_parameters = {
        "source": parameters_dict.get("source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "to_json": parameters_dict.get("to_json", False),
    }

    sql_template = Template(metadata_query)
    return sql_template.render(metadata_parameters)


def _latest_query(parameters_dict: dict) -> str:
    latest_query = (
        "WITH latest AS (SELECT * FROM "
        "{% if source is defined and source is not none %}"
        "`{{ source|lower }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_events_latest` "
        "{% endif %}"
        "{% if tag_names is defined and tag_names|length > 0 %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        " WHERE UPPER(`{{ tagname_column }}`) IN ('{{ tag_names | join('\\', \\'') | upper }}') "
        "{% else %}"
        " WHERE `{{ tagname_column }}` IN ('{{ tag_names | join('\\', \\'') }}') "
        "{% endif %}"
        "{% endif %}"
        "ORDER BY `{{ tagname_column }}` ) "
        "{% if display_uom is defined and display_uom == true %}"
        'SELECT {% if to_json is defined and to_json == true %}to_json(struct(l.*, m.`UoM), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}l.*, m.`UoM`{% endif %} FROM latest l '
        "LEFT OUTER JOIN "
        "{% if metadata_source is defined and metadata_source is not none %}"
        "{{ metadata_source|lower }} m ON l.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` m ON l.`{{ tagname_column }}` = m.`{{ tagname_column }}` "
        "{% endif %}"
        "{% else %}"
        'SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM latest '
        "{% endif %}"
        "{% if limit is defined and limit is not none %}"
        "LIMIT {{ limit }} "
        "{% endif %}"
        "{% if offset is defined and offset is not none %}"
        "OFFSET {{ offset }} "
        "{% endif %}"
    )

    latest_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "display_uom": parameters_dict.get("display_uom", False),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json": parameters_dict.get("to_json", False),
    }

    sql_template = Template(latest_query)
    return sql_template.render(latest_parameters)


def _build_compact_linear_twa_query(parameters_dict: dict) -> str:
    tag_names = list(dict.fromkeys(parameters_dict["tag_names"]))
    tag_name = tag_names[0]
    timestamp_column = parameters_dict.get("timestamp_column", "EventTime")
    tagname_column = parameters_dict.get("tagname_column", "TagName")
    status_column = parameters_dict.get("status_column") or "Status"
    value_column = parameters_dict.get("value_column", "Value")
    time_zone = parameters_dict["time_zone"]
    start_date = parameters_dict["start_date"]
    end_date = parameters_dict["end_date"]
    start_datetime = parameters_dict["start_datetime"]
    end_datetime = parameters_dict["end_datetime"]
    window_length = parameters_dict.get(
        "_linear_window_length",
        parameters_dict.get("linear_window_length", parameters_dict["window_length"]),
    )
    previous_window_length = parameters_dict.get(
        "_linear_previous_window_length", window_length
    )
    next_window_length = parameters_dict.get(
        "_linear_next_window_length", window_length
    )

    if parameters_dict.get("source"):
        source_table = f"`{parameters_dict['source'].lower()}`"
    else:
        source_table = (
            f"`{parameters_dict['business_unit'].lower()}`.`sensors`.`"
            f"{parameters_dict['asset'].lower()}_{parameters_dict['data_security_level'].lower()}"
            f"_events_{parameters_dict['data_type'].lower()}`"
        )

    include_status = parameters_dict.get("status_column", "Status") is not None
    status_sql = f"`{status_column}`" if include_status else "'Good' AS `Status`"
    bad_filter = ""
    if include_status and not parameters_dict.get("include_bad_data", False):
        bad_filter = f" AND `{status_column}` <> 'Bad'"

    step = parameters_dict["step"]
    case_insensitive = parameters_dict.get("case_insensitivity_tag_search", False)
    selected_tag = tag_name.upper() if case_insensitive else tag_name
    source_tag = (
        f"UPPER(s.`{tagname_column}`)" if case_insensitive else f"s.`{tagname_column}`"
    )
    tag_filter = (
        f"UPPER(s.`{tagname_column}`) = UPPER('{tag_name}')"
        if case_insensitive
        else f"s.`{tagname_column}` = '{tag_name}'"
    )
    tag_expression = f"'{selected_tag}'"
    if len(tag_names) > 1:
        selected_tags = list(
            dict.fromkeys(tag.upper() if case_insensitive else tag for tag in tag_names)
        )
        quoted_tags = "', '".join(selected_tags)
        tag_filter = f"{source_tag} IN ('{quoted_tags}')"
        tag_expression = f"explode(array('{quoted_tags}'))"
    metadata_cte = ""
    step_value = "false"
    step_join = ""
    if step == "metadata":
        metadata_source = parameters_dict.get("metadata_source")
        metadata_table = (
            metadata_source.lower()
            if metadata_source
            else (
                f"`{parameters_dict['business_unit'].lower()}`.`sensors`.`"
                f"{parameters_dict['asset'].lower()}_{parameters_dict['data_security_level'].lower()}_metadata`"
            )
        )
        metadata_tagname_column = parameters_dict.get(
            "metadata_tagname_column", "TagName"
        )
        metadata_filter = (
            f"UPPER(m.`{metadata_tagname_column}`) = UPPER('{tag_name}')"
            if case_insensitive
            else f"m.`{metadata_tagname_column}` = '{tag_name}'"
        )
        if len(tag_names) > 1:
            metadata_tag = (
                f"UPPER(m.`{metadata_tagname_column}`)"
                if case_insensitive
                else f"m.`{metadata_tagname_column}`"
            )
            metadata_cte = (
                f"metadata_modes AS (SELECT {metadata_tag} AS `{tagname_column}`, "
                f"COALESCE(MAX(m.`Step`), false) AS Step FROM {metadata_table} m "
                f"WHERE {metadata_tag} IN ('{quoted_tags}') GROUP BY {metadata_tag}), "
            )
            step_value = "COALESCE(m.Step, false)"
            step_join = f" LEFT JOIN metadata_modes m ON f.`{tagname_column}` = m.`{tagname_column}`"
        else:
            metadata_cte = (
                f"metadata_mode AS (SELECT COALESCE(MAX(m.`Step`), false) AS Step "
                f"FROM {metadata_table} m WHERE {metadata_filter}), "
            )
            step_value = "(SELECT Step FROM metadata_mode)"

    source_events_from = f"FROM {source_table} s WHERE {tag_filter}"
    source_status = f"s.`{status_column}`" if include_status else "'Good' AS `Status`"
    interval = f"{parameters_dict['time_interval_rate']} {parameters_dict['time_interval_unit']}"

    compact_query = (
        f"WITH {metadata_cte}source_events AS (SELECT DISTINCT {source_tag} AS `{tagname_column}`, "
        f"from_utc_timestamp(date_trunc('millisecond', s.`{timestamp_column}`), '{time_zone}') AS `{timestamp_column}`, "
        f"{source_status}, CAST(s.`{value_column}` AS DOUBLE) AS `{value_column}` "
        f"{source_events_from} "
        f"AND s.`{timestamp_column}` >= timestampadd(day, -{previous_window_length}, to_timestamp('{start_date}')) "
        f"AND s.`{timestamp_column}` <= timestampadd(day, {next_window_length}, to_timestamp('{end_date}')){bad_filter.replace(f'`{status_column}`', f's.`{status_column}`')}), "
        f"boundary_times AS (SELECT `{tagname_column}`, MAX(CASE WHEN `{timestamp_column}` < to_timestamp('{start_date}') THEN `{timestamp_column}` END) AS PreviousEventTime, "
        f"MIN(CASE WHEN `{timestamp_column}` > to_timestamp('{end_date}') THEN `{timestamp_column}` END) AS NextEventTime FROM source_events GROUP BY `{tagname_column}`), "
        f"raw_events AS (SELECT `{tagname_column}`, `{timestamp_column}`, `{status_column}`, `{value_column}` FROM source_events), "
        f"date_array AS (SELECT explode(array_union(sequence(from_utc_timestamp(to_timestamp('{start_date}'), '{time_zone}'), from_utc_timestamp(to_timestamp('{end_date}'), '{time_zone}'), INTERVAL '{interval}'), array(from_utc_timestamp(to_timestamp('{end_date}'), '{time_zone}')))) AS `{timestamp_column}`, {tag_expression} AS `{tagname_column}`), "
        f"boundary_events AS (SELECT `{tagname_column}`, `{timestamp_column}`, first(`{status_column}`, true) AS `{status_column}`, first(`{value_column}`, true) AS `{value_column}`, max(is_boundary) AS is_boundary FROM (SELECT `{tagname_column}`, `{timestamp_column}`, `{status_column}`, `{value_column}`, false AS is_boundary FROM raw_events UNION ALL SELECT `{tagname_column}`, `{timestamp_column}`, CAST(NULL AS STRING) AS `{status_column}`, CAST(NULL AS DOUBLE) AS `{value_column}`, true AS is_boundary FROM date_array) timeline GROUP BY `{tagname_column}`, `{timestamp_column}`), "
        f"fill_status AS (SELECT *, last_value(CASE WHEN is_boundary THEN `{timestamp_column}` END, true) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS window_start, last_value(`{status_column}`, true) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS `Fill_{status_column}`, CASE WHEN last_value(`{status_column}`, true) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) <> 'Bad' THEN `{value_column}` ELSE null END AS `Good_{value_column}` FROM boundary_events), "
        f"fill_value AS (SELECT *, last_value(`Good_{value_column}`, true) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS `Fill_{value_column}` FROM fill_status), "
        f"fill_step AS (SELECT f.*, {step_value} AS Step FROM fill_value f{step_join}), "
        f"event_bounds AS (SELECT *, last_value(CASE WHEN `Good_{value_column}` IS NOT NULL THEN struct(`{timestamp_column}` AS EventTime, `Good_{value_column}` AS Value) END, true) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS Previous_Event, last_value(CASE WHEN `Good_{value_column}` IS NOT NULL THEN struct(`{timestamp_column}` AS EventTime, `Good_{value_column}` AS Value) END, true) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}` DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS Next_Event FROM fill_step), "
        f"interpolate AS (SELECT f.*, CASE WHEN f.Step = false AND f.`{status_column}` IS NULL AND f.`{value_column}` IS NULL THEN f.Previous_Event.EventTime ELSE NULL END AS `Previous_{timestamp_column}`, CASE WHEN f.Step = false AND f.`{status_column}` IS NULL AND f.`{value_column}` IS NULL THEN f.Previous_Event.Value ELSE NULL END AS `Previous_Fill_{value_column}`, lead(f.`{timestamp_column}`) OVER (PARTITION BY f.`{tagname_column}` ORDER BY f.`{timestamp_column}`) AS `Next_{timestamp_column}`, CASE WHEN f.Step = false AND f.`{status_column}` IS NULL AND f.`{value_column}` IS NULL THEN f.Next_Event.Value ELSE NULL END AS `Next_Fill_{value_column}`, CASE WHEN f.Step = false AND f.`{status_column}` IS NULL AND f.`{value_column}` IS NULL THEN f.Previous_Event.Value + ((f.Next_Event.Value - f.Previous_Event.Value) * ((CAST(f.`{timestamp_column}` AS DOUBLE) - CAST(f.Previous_Event.EventTime AS DOUBLE)) / (CAST(f.Next_Event.EventTime AS DOUBLE) - CAST(f.Previous_Event.EventTime AS DOUBLE)))) ELSE NULL END AS `Interpolated_{value_column}`, coalesce(CASE WHEN f.Step = false AND f.`{status_column}` IS NULL AND f.`{value_column}` IS NULL THEN f.Previous_Event.Value + ((f.Next_Event.Value - f.Previous_Event.Value) * ((CAST(f.`{timestamp_column}` AS DOUBLE) - CAST(f.Previous_Event.EventTime AS DOUBLE)) / (CAST(f.Next_Event.EventTime AS DOUBLE) - CAST(f.Previous_Event.EventTime AS DOUBLE)))) ELSE NULL END, f.`Fill_{value_column}`) AS `Event_{value_column}` FROM event_bounds f), "
        f"twa_calculations AS (SELECT *, lead(`Fill_{status_column}`) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}`) AS `Next_{status_column}`, CASE WHEN `Fill_{status_column}` <> 'Bad' THEN lead(`Event_{value_column}`) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}`) ELSE 0 END AS `Next_{value_column}`, CASE WHEN `Fill_{status_column}` <> 'Bad' AND lead(`{timestamp_column}`) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}`) IS NOT NULL THEN ((cast(lead(`{timestamp_column}`) OVER (PARTITION BY `{tagname_column}` ORDER BY `{timestamp_column}`) AS double) - cast(`{timestamp_column}` AS double))/60) ELSE 0 END AS good_minutes FROM interpolate), "
        f"twa AS (SELECT `{tagname_column}`, `window_start` AS `{timestamp_column}`, sum(CASE WHEN Step THEN `Event_{value_column}` * good_minutes ELSE ((`Event_{value_column}` + `Next_{value_column}`)*0.5)*good_minutes END)/sum(good_minutes) AS `{value_column}` FROM twa_calculations WHERE `window_start` IS NOT NULL AND `window_start` < from_utc_timestamp(to_timestamp('{end_date}'), '{time_zone}') GROUP BY `{tagname_column}`, `window_start`), "
        f"project AS (SELECT * FROM twa WHERE `{timestamp_column}` >= to_timestamp('{start_datetime}') AND `{timestamp_column}` <= to_timestamp('{end_datetime}')) "
    )

    if parameters_dict.get("to_json", False):
        compact_query += "SELECT to_json(struct(*), map('timestampFormat', 'yyyy-MM-dd\\'T\\'HH:mm:ss.SSSSSSSSSXXX')) AS Value FROM project"
    else:
        compact_query += "SELECT * FROM project"
    compact_query += f" ORDER BY `{tagname_column}`, `{timestamp_column}`"
    if parameters_dict.get("limit") is not None:
        compact_query += f" LIMIT {parameters_dict['limit']}"
    if parameters_dict.get("offset") is not None:
        compact_query += f" OFFSET {parameters_dict['offset']}"
    return compact_query


def _time_weighted_average_query(parameters_dict: dict) -> str:
    if (
        len(parameters_dict.get("tag_names", [])) >= 1
        and parameters_dict.get("step") in ("false", "metadata")
        and not parameters_dict.get("pivot", False)
        and not parameters_dict.get("display_uom", False)
        and not (
            parameters_dict.get("step") == "metadata"
            and not parameters_dict.get("step_was_provided", False)
        )
    ):
        parameters_dict["start_datetime"] = datetime.strptime(
            parameters_dict["start_date"], TIMESTAMP_FORMAT
        ).strftime("%Y-%m-%dT%H:%M:%S")
        parameters_dict["end_datetime"] = datetime.strptime(
            parameters_dict["end_date"], TIMESTAMP_FORMAT
        ).strftime("%Y-%m-%dT%H:%M:%S")
        return _build_compact_linear_twa_query(parameters_dict)

    parameters_dict["start_datetime"] = datetime.strptime(
        parameters_dict["start_date"], TIMESTAMP_FORMAT
    ).strftime("%Y-%m-%dT%H:%M:%S")
    parameters_dict["end_datetime"] = datetime.strptime(
        parameters_dict["end_date"], TIMESTAMP_FORMAT
    ).strftime("%Y-%m-%dT%H:%M:%S")

    time_weighted_average_query = (
        "{% if step == 'false' %}"
        'WITH source_events AS (SELECT DISTINCT `{{ tagname_column }}`, `{{ timestamp_column }}` AS _TwaSourceTime, from_utc_timestamp(date_trunc("millisecond",`{{ timestamp_column }}`), "{{ time_zone }}") AS `{{ timestamp_column }}`, {% if include_status is defined and include_status == true %} `{{ status_column }}`, {% else %} \'Good\' AS `Status`, {% endif %} CAST(`{{ value_column }}` AS DOUBLE) AS `{{ value_column }}` FROM '
        "{% if source is defined and source is not none %}`{{ source|lower }}` {% else %}`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_events_{{ data_type|lower }}` {% endif %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        "WHERE UPPER(`{{ tagname_column }}`) IN ('{{ tag_names | join('\\', \\'') | upper }}') "
        "{% else %}"
        "WHERE `{{ tagname_column }}` IN ('{{ tag_names | join('\\', \\'') }}') "
        "{% endif %}"
        'AND `{{ timestamp_column }}` >= timestampadd(day, -{{ linear_window_length }}, to_timestamp("{{ start_date }}")) AND `{{ timestamp_column }}` <= timestampadd(day, {{ linear_window_length }}, to_timestamp("{{ end_date }}")) '
        "{% if include_status is defined and include_status == true and include_bad_data is defined and include_bad_data == false %} AND `{{ status_column }}` <> 'Bad' {% endif %}), "
        'boundary_times AS (SELECT `{{ tagname_column }}`, max(CASE WHEN _TwaSourceTime < to_timestamp("{{ start_date }}") THEN _TwaSourceTime END) AS PreviousEventTime, min(CASE WHEN _TwaSourceTime > to_timestamp("{{ end_date }}") THEN _TwaSourceTime END) AS NextEventTime '
        "{% if adaptive_linear_search %}, max(CASE WHEN _TwaSourceTime <= to_timestamp(\"{{ start_date }}\") AND `{{ status_column }}` <> 'Bad' AND `{{ value_column }}` IS NOT NULL THEN 1 ELSE 0 END) AS HasPrevious, max(CASE WHEN _TwaSourceTime >= to_timestamp(\"{{ end_date }}\") AND `{{ status_column }}` <> 'Bad' AND `{{ value_column }}` IS NOT NULL THEN 1 ELSE 0 END) AS HasNext {% endif %} "
        "FROM source_events GROUP BY `{{ tagname_column }}`), "
        'raw_events AS (SELECT DISTINCT events.`{{ tagname_column }}`, events.`{{ timestamp_column }}`, events.`{{ status_column }}`, events.`{{ value_column }}` FROM source_events events LEFT JOIN boundary_times bounds ON events.`{{ tagname_column }}` = bounds.`{{ tagname_column }}` WHERE (events._TwaSourceTime >= timestampadd(day, -{{ linear_window_length }}, to_timestamp("{{ start_date }}")) AND events._TwaSourceTime <= timestampadd(day, {{ linear_window_length }}, to_timestamp("{{ end_date }}"))) OR events._TwaSourceTime = bounds.PreviousEventTime OR events._TwaSourceTime = bounds.NextEventTime) '
        "{% elif step == 'metadata' and step_was_provided %}"
        "WITH metadata_modes AS (SELECT requested.`{{ tagname_column }}`, IFNULL(m.Step, false) AS Step FROM (SELECT explode(array('"
        "{{ tag_names | join('\\', \\'') }}"
        "')) AS `{{ tagname_column }}`) requested LEFT JOIN "
        "{% if metadata_source is defined and metadata_source is not none %}"
        "{{ metadata_source|lower }} m ON requested.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}`), "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` m ON requested.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}`), "
        "{% endif %}"
        'source_events AS (SELECT DISTINCT `{{ tagname_column }}`, `{{ timestamp_column }}` AS _TwaSourceTime, from_utc_timestamp(date_trunc("millisecond",`{{ timestamp_column }}`), "{{ time_zone }}") AS `{{ timestamp_column }}`, {% if include_status is defined and include_status == true %} `{{ status_column }}`, {% else %} \'Good\' AS `Status`, {% endif %} CAST(`{{ value_column }}` AS DOUBLE) AS `{{ value_column }}` FROM {% if source is defined and source is not none %}`{{ source|lower }}`{% else %}`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_events_{{ data_type|lower }}`{% endif %} '
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}WHERE UPPER(`{{ tagname_column }}`) IN ('{{ tag_names | join(\"', '\") | upper }}') AND UPPER(`{{ tagname_column }}`) IN (SELECT UPPER(`{{ tagname_column }}`) FROM metadata_modes WHERE Step = false) {% else %}WHERE `{{ tagname_column }}` IN ('{{ tag_names | join(\"', '\") }}') AND `{{ tagname_column }}` IN (SELECT `{{ tagname_column }}` FROM metadata_modes WHERE Step = false) {% endif %}"
        'AND `{{ timestamp_column }}` >= timestampadd(day, -{{ linear_window_length }}, to_timestamp("{{ start_date }}")) AND `{{ timestamp_column }}` <= timestampadd(day, {{ linear_window_length }}, to_timestamp("{{ end_date }}")) '
        "{% if include_status is defined and include_status == true and include_bad_data is defined and include_bad_data == false %} AND `{{ status_column }}` <> 'Bad' {% endif %}), "
        'boundary_times AS (SELECT `{{ tagname_column }}`, max(CASE WHEN _TwaSourceTime < to_timestamp("{{ start_date }}") THEN _TwaSourceTime END) AS PreviousEventTime, min(CASE WHEN _TwaSourceTime > to_timestamp("{{ end_date }}") THEN _TwaSourceTime END) AS NextEventTime '
        "{% if adaptive_linear_search %}, max(CASE WHEN _TwaSourceTime <= to_timestamp(\"{{ start_date }}\") AND `{{ status_column }}` <> 'Bad' AND `{{ value_column }}` IS NOT NULL THEN 1 ELSE 0 END) AS HasPrevious, max(CASE WHEN _TwaSourceTime >= to_timestamp(\"{{ end_date }}\") AND `{{ status_column }}` <> 'Bad' AND `{{ value_column }}` IS NOT NULL THEN 1 ELSE 0 END) AS HasNext {% endif %} "
        "FROM source_events GROUP BY `{{ tagname_column }}`), "
        'linear_raw_events AS (SELECT DISTINCT events.`{{ tagname_column }}`, events.`{{ timestamp_column }}`, events.`{{ status_column }}`, events.`{{ value_column }}` FROM source_events events LEFT JOIN boundary_times bounds ON events.`{{ tagname_column }}` = bounds.`{{ tagname_column }}` WHERE (events._TwaSourceTime >= timestampadd(day, -{{ linear_window_length }}, to_timestamp("{{ start_date }}")) AND events._TwaSourceTime <= timestampadd(day, {{ linear_window_length }}, to_timestamp("{{ end_date }}"))) OR events._TwaSourceTime = bounds.PreviousEventTime OR events._TwaSourceTime = bounds.NextEventTime), '
        'step_raw_events AS (SELECT DISTINCT `{{ tagname_column }}`, from_utc_timestamp(date_trunc("millisecond",`{{ timestamp_column }}`), "{{ time_zone }}") AS `{{ timestamp_column }}`, {% if include_status is defined and include_status == true %} `{{ status_column }}`, {% else %} \'Good\' AS `Status`, {% endif %} CAST(`{{ value_column }}` AS DOUBLE) AS `{{ value_column }}` FROM {% if source is defined and source is not none %}`{{ source|lower }}`{% else %}`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_events_{{ data_type|lower }}`{% endif %} '
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        'WHERE `{{ timestamp_column }}` >= timestampadd(day, -{{ window_length }}, to_timestamp("{{ start_date }}")) AND `{{ timestamp_column }}` <= timestampadd(day, {{ window_length }}, to_timestamp("{{ end_date }}")) AND UPPER(`{{ tagname_column }}`) IN (\'{{ tag_names | join("\', \'") | upper }}\') AND UPPER(`{{ tagname_column }}`) IN (SELECT UPPER(`{{ tagname_column }}`) FROM metadata_modes WHERE Step = true) '
        "{% else %}"
        'WHERE `{{ timestamp_column }}` >= timestampadd(day, -{{ window_length }}, to_timestamp("{{ start_date }}")) AND `{{ timestamp_column }}` <= timestampadd(day, {{ window_length }}, to_timestamp("{{ end_date }}")) AND `{{ tagname_column }}` IN (\'{{ tag_names | join("\', \'") }}\') AND `{{ tagname_column }}` IN (SELECT `{{ tagname_column }}` FROM metadata_modes WHERE Step = true) '
        "{% endif %}"
        "{% if include_status is defined and include_status == true and include_bad_data is defined and include_bad_data == false %} AND `{{ status_column }}` <> 'Bad' {% endif %}), "
        "raw_events AS (SELECT * FROM linear_raw_events UNION ALL SELECT * FROM step_raw_events) "
        "{% else %}"
        'WITH raw_events AS (SELECT DISTINCT `{{ tagname_column }}`, from_utc_timestamp(date_trunc("millisecond",`{{ timestamp_column }}`), "{{ time_zone }}") AS `{{ timestamp_column }}`, {% if include_status is defined and include_status == true %} `{{ status_column }}`, {% else %} \'Good\' AS `Status`, {% endif %} CAST(`{{ value_column }}` AS DOUBLE) AS `{{ value_column }}` FROM '
        "{% if source is defined and source is not none %}"
        "`{{ source|lower }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_events_{{ data_type|lower }}` "
        "{% endif %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        "WHERE `{{ timestamp_column }}` >= timestampadd(day, -{{ window_length }}, date_trunc('day', to_timestamp(\"{{ start_date }}\"))) AND `{{ timestamp_column }}` < timestampadd(day, {{ window_length + 1 }}, date_trunc('day', to_timestamp(\"{{ end_date }}\"))) AND UPPER(`{{ tagname_column }}`) IN ('{{ tag_names | join('\\', \\'') | upper }}')  "
        "{% else %}"
        "WHERE `{{ timestamp_column }}` >= timestampadd(day, -{{ window_length }}, date_trunc('day', to_timestamp(\"{{ start_date }}\"))) AND `{{ timestamp_column }}` < timestampadd(day, {{ window_length + 1 }}, date_trunc('day', to_timestamp(\"{{ end_date }}\"))) AND `{{ tagname_column }}` IN ('{{ tag_names | join('\\', \\'') }}') "
        "{% endif %}"
        "{% if include_status is defined and include_status == true and include_bad_data is defined and include_bad_data == false %} AND `{{ status_column }}` <> 'Bad' {% endif %}) "
        "{% endif %}"
        "{% if adaptive_linear_search %}"
        ",boundary_status AS (SELECT `{{ tagname_column }}`, CASE WHEN HasPrevious = 1 AND HasNext = 1 THEN 0 ELSE 1 END AS BoundarySearchIncomplete FROM boundary_times) "
        "{% endif %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        "{% if adaptive_linear_search %}"
        ",requested_twa_tags AS (SELECT explode(array('{{ tag_names | join(\"','\") }}')) AS `{{ tagname_column }}`) "
        ',date_array_base AS (SELECT DISTINCT explode(sequence(from_utc_timestamp(to_timestamp("{{ start_date }}"), "{{ time_zone }}"), from_utc_timestamp(to_timestamp("{{ end_date }}"), "{{ time_zone }}"), INTERVAL \'{{ time_interval_rate + \' \' + time_interval_unit }}\')) AS `{{ timestamp_column }}`, explode(array(raw_tags.`{{ tagname_column }}`)) AS `{{ tagname_column }}` FROM raw_events raw_tags UNION ALL SELECT explode(sequence(from_utc_timestamp(to_timestamp("{{ start_date }}"), "{{ time_zone }}"), from_utc_timestamp(to_timestamp("{{ end_date }}"), "{{ time_zone }}"), INTERVAL \'{{ time_interval_rate + \' \' + time_interval_unit }}\')) AS `{{ timestamp_column }}`, explode(array(requested.`{{ tagname_column }}`)) AS `{{ tagname_column }}` FROM requested_twa_tags requested WHERE NOT EXISTS (SELECT 1 FROM raw_events found WHERE UPPER(found.`{{ tagname_column }}`) = UPPER(requested.`{{ tagname_column }}`))) '
        "{% else %}"
        ',date_array_base AS (SELECT DISTINCT explode(sequence(from_utc_timestamp(to_timestamp("{{ start_date }}"), "{{ time_zone }}"), from_utc_timestamp(to_timestamp("{{ end_date }}"), "{{ time_zone }}"), INTERVAL \'{{ time_interval_rate + \' \' + time_interval_unit }}\')) AS `{{ timestamp_column }}`, explode(array(`{{ tagname_column }}`)) AS `{{ tagname_column }}` FROM raw_events) '
        "{% endif %}"
        "{% else %}"
        ",date_array_base AS (SELECT explode(sequence(from_utc_timestamp(to_timestamp(\"{{ start_date }}\"), \"{{ time_zone }}\"), from_utc_timestamp(to_timestamp(\"{{ end_date }}\"), \"{{ time_zone }}\"), INTERVAL '{{ time_interval_rate + ' ' + time_interval_unit }}')) AS `{{ timestamp_column }}`, explode(array('{{ tag_names | join('\\', \\'') }}')) AS `{{ tagname_column }}`) "
        "{% endif %}"
        ',date_array AS (SELECT * FROM date_array_base UNION SELECT from_utc_timestamp(to_timestamp("{{ end_date }}"), "{{ time_zone }}") AS `{{ timestamp_column }}`, `{{ tagname_column }}` FROM date_array_base) '
        "{% if step == 'false' or (step == 'metadata' and step_was_provided) %}"
        ",boundary_events AS (SELECT a.`{{ tagname_column }}` AS `{{ tagname_column }}`, a.`{{ timestamp_column }}` AS `{{ timestamp_column }}`, b.`{{ status_column }}`, b.`{{ value_column }}` FROM date_array a LEFT JOIN raw_events b ON a.`{{ timestamp_column }}` = b.`{{ timestamp_column }}` AND a.`{{ tagname_column }}` = b.`{{ tagname_column }}` "
        "UNION ALL SELECT b.`{{ tagname_column }}`, b.`{{ timestamp_column }}`, b.`{{ status_column }}`, b.`{{ value_column }}` FROM raw_events b LEFT ANTI JOIN date_array a ON a.`{{ timestamp_column }}` = b.`{{ timestamp_column }}` AND a.`{{ tagname_column }}` = b.`{{ tagname_column }}` "
        ") "
        "{% else %}"
        ",boundary_events AS (SELECT coalesce(a.`{{ tagname_column }}`, b.`{{ tagname_column }}`) AS `{{ tagname_column }}`, coalesce(a.`{{ timestamp_column }}`, b.`{{ timestamp_column }}`) AS `{{ timestamp_column }}`, b.`{{ status_column }}`, b.`{{ value_column }}` FROM date_array a FULL OUTER JOIN raw_events b ON a.`{{ timestamp_column }}` = b.`{{ timestamp_column }}` AND a.`{{ tagname_column }}` = b.`{{ tagname_column }}`) "
        "{% endif %}"
        ",window_buckets AS (SELECT `{{ timestamp_column }}` AS window_start, LEAD(`{{ timestamp_column }}`) OVER (ORDER BY `{{ timestamp_column }}`) AS window_end FROM (SELECT distinct `{{ timestamp_column }}` FROM date_array) ) "
        ",window_events AS (SELECT /*+ RANGE_JOIN(b, {{ range_join_seconds }} ) */ b.`{{ tagname_column }}`, b.`{{ timestamp_column }}`, a.window_start AS `Window{{ timestamp_column }}`, b.`{{ status_column }}`, b.`{{ value_column }}` FROM boundary_events b LEFT OUTER JOIN window_buckets a ON a.window_start <= b.`{{ timestamp_column }}` AND a.window_end > b.`{{ timestamp_column }}`) "
        ',fill_status AS (SELECT *, last_value(`{{ status_column }}`, true) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS `Fill_{{ status_column }}`, CASE WHEN `Fill_{{ status_column }}` <> "Bad" THEN `{{ value_column }}` ELSE null END AS `Good_{{ value_column }}` FROM window_events) '
        ",fill_value AS (SELECT *, last_value(`Good_{{ value_column }}`, true) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS `Fill_{{ value_column }}` FROM fill_status) "
        '{% if step is defined and step == "metadata" %} '
        ",fill_step AS (SELECT f.*, IFNULL(m.Step, false) AS Step FROM fill_value f "
        "LEFT JOIN "
        "{% if metadata_source is defined and metadata_source is not none %}"
        "{{ metadata_source|lower }} m ON f.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}`) "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` m ON f.`{{ tagname_column }}` = m.`{{ tagname_column }}`) "
        "{% endif %}"
        # "LEFT JOIN "
        # "{% if source_metadata is defined and source_metadata is not none %}"
        # "`{{ source_metadata|lower }}` "
        # "{% else %}"
        # "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` "
        # "{% endif %}"
        # "m ON f.`{{ tagname_column }}` = m.`{{ tagname_column }}`) "
        "{% else %}"
        ",fill_step AS (SELECT *, {{ step }} AS Step FROM fill_value) "
        "{% endif %}"
        "{% if step == 'false' or (step == 'metadata' and step_was_provided) %}"
        ",event_bounds AS (SELECT `{{ tagname_column }}`, `{{ timestamp_column }}`, last_value(CASE WHEN `Good_{{ value_column }}` IS NOT NULL THEN struct(`{{ timestamp_column }}` AS EventTime, `Good_{{ value_column }}` AS Value) END, true) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS Previous_Event, last_value(CASE WHEN `Good_{{ value_column }}` IS NOT NULL THEN struct(`{{ timestamp_column }}` AS EventTime, `Good_{{ value_column }}` AS Value) END, true) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS Next_Event FROM fill_step WHERE Step = false) "
        ",interpolate AS (SELECT f.*, CASE WHEN f.`Step` = false AND f.`{{ status_column }}` IS NULL AND f.`{{ value_column }}` IS NULL THEN b.Previous_Event.EventTime ELSE NULL END AS `Previous_{{ timestamp_column }}`, CASE WHEN f.`Step` = false AND f.`{{ status_column }}` IS NULL AND f.`{{ value_column }}` IS NULL THEN b.Previous_Event.Value ELSE NULL END AS `Previous_Fill_{{ value_column }}`, "
        "lead(f.`{{ timestamp_column }}`) OVER (PARTITION BY f.`{{ tagname_column }}` ORDER BY f.`{{ timestamp_column }}`) AS `Next_{{ timestamp_column }}`, CASE WHEN f.`Step` = false AND f.`{{ status_column }}` IS NULL AND f.`{{ value_column }}` IS NULL THEN b.Next_Event.Value ELSE NULL END AS `Next_Fill_{{ value_column }}`, CASE WHEN f.`Step` = false AND f.`{{ status_column }}` IS NULL AND f.`{{ value_column }}` IS NULL THEN b.Previous_Event.Value + ((b.Next_Event.Value - b.Previous_Event.Value) * ((CAST(f.`{{ timestamp_column }}` AS DOUBLE) - CAST(b.Previous_Event.EventTime AS DOUBLE)) / (CAST(b.Next_Event.EventTime AS DOUBLE) - CAST(b.Previous_Event.EventTime AS DOUBLE)))) ELSE NULL END AS `Interpolated_{{ value_column }}`, coalesce(`Interpolated_{{ value_column }}`, f.`Fill_{{ value_column }}`) AS `Event_{{ value_column }}` FROM fill_step f LEFT JOIN event_bounds b ON f.`{{ tagname_column }}` = b.`{{ tagname_column }}` AND f.`{{ timestamp_column }}` = b.`{{ timestamp_column }}`)"
        "{% else %}"
        ",interpolate AS (SELECT *, CASE WHEN `Step` = false AND `{{ status_column }}` IS NULL AND `{{ value_column }}` IS NULL THEN lag(`{{ timestamp_column }}`) OVER ( PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ) ELSE NULL END AS `Previous_{{ timestamp_column }}`, CASE WHEN `Step` = false AND `{{ status_column }}` IS NULL AND `{{ value_column }}` IS NULL THEN lag(`Fill_{{ value_column }}`) OVER ( PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ) ELSE NULL END AS `Previous_Fill_{{ value_column }}`, "
        "lead(`{{ timestamp_column }}`) OVER ( PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ) AS `Next_{{ timestamp_column }}`, CASE WHEN `Step` = false AND `{{ status_column }}` IS NULL AND `{{ value_column }}` IS NULL THEN lead(`Fill_{{ value_column }}`) OVER ( PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ) ELSE NULL END AS `Next_Fill_{{ value_column }}`, CASE WHEN `Step` = false AND `{{ status_column }}` IS NULL AND `{{ value_column }}` IS NULL THEN `Previous_Fill_{{ value_column }}` + ( (`Next_Fill_{{ value_column }}` - `Previous_Fill_{{ value_column }}`) * ( ( CAST(`{{ timestamp_column }}` AS DOUBLE) - CAST(`Previous_{{ timestamp_column }}` AS DOUBLE) ) / ( CAST(`Next_{{ timestamp_column }}` AS DOUBLE) - CAST(`Previous_{{ timestamp_column }}` AS DOUBLE) ) ) ) ELSE NULL END AS `Interpolated_{{ value_column }}`, coalesce(`Interpolated_{{ value_column }}`, `Fill_{{ value_column }}`) as `Event_{{ value_column }}` FROM fill_step )"
        "{% endif %}"
        ",twa_calculations AS (SELECT `{{ tagname_column }}`, `{{ timestamp_column }}`, `Window{{ timestamp_column }}`, `Step`, `{{ status_column }}`, `{{ value_column }}`, `Previous_{{ timestamp_column }}`, `Previous_Fill_{{ value_column }}`, `Next_{{ timestamp_column }}`, `Next_Fill_{{ value_column }}`, `Interpolated_{{ value_column }}`, `Fill_{{ status_column }}`, `Fill_{{ value_column }}`, `Event_{{ value_column }}`, lead(`Fill_{{ status_column }}`) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}`) AS `Next_{{ status_column }}` "
        ', CASE WHEN `Next_{{ status_column }}` <> "Bad" OR (`Fill_{{ status_column }}` <> "Bad" AND `Next_{{ status_column }}` = "Bad") THEN lead(`Event_{{ value_column }}`) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}`) ELSE `{{ value_column }}` END AS `Next_{{ value_column }}_For_{{ status_column }}` '
        ', CASE WHEN `Fill_{{ status_column }}` <> "Bad" THEN `Next_{{ value_column }}_For_{{ status_column }}` ELSE 0 END AS `Next_{{ value_column }}` '
        ', CASE WHEN `Fill_{{ status_column }}` <> "Bad" AND `Next_{{ status_column }}` <> "Bad" THEN ((cast(`Next_{{ timestamp_column }}` AS double) - cast(`{{ timestamp_column }}` AS double)) / 60) WHEN `Fill_{{ status_column }}` <> "Bad" AND `Next_{{ status_column }}` = "Bad" THEN ((cast(`Next_{{ timestamp_column }}` AS double) - cast(`{{ timestamp_column }}` AS double)) / 60) ELSE 0 END AS good_minutes '
        ", CASE WHEN Step == false THEN ((`Event_{{ value_column }}` + `Next_{{ value_column }}`) * 0.5) * good_minutes ELSE (`Event_{{ value_column }}` * good_minutes) END AS twa_value FROM interpolate) "
        "{% if adaptive_linear_search %}"
        ",twa AS (SELECT c.`{{ tagname_column }}`, c.`Window{{ timestamp_column }}` AS `{{ timestamp_column }}`, sum(c.twa_value) / sum(c.good_minutes) AS `{{ value_column }}`, coalesce(max(CASE WHEN c.`Step` = false THEN b.BoundarySearchIncomplete ELSE 0 END), 1) AS BoundarySearchIncomplete FROM twa_calculations c LEFT JOIN boundary_status b ON c.`{{ tagname_column }}` = b.`{{ tagname_column }}` GROUP BY c.`{{ tagname_column }}`, c.`Window{{ timestamp_column }}`) "
        "{% else %}"
        ",twa AS (SELECT `{{ tagname_column }}`, `Window{{ timestamp_column }}` AS `{{ timestamp_column }}`, sum(twa_value) / sum(good_minutes) AS `{{ value_column }}` from twa_calculations GROUP BY `{{ tagname_column }}`, `Window{{ timestamp_column }}`) "
        "{% endif %}"
        "{% if adaptive_linear_search %}"
        ',project AS (SELECT `{{ tagname_column }}`, `{{ timestamp_column }}`, `{{ value_column }}` FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}")) '
        "{% else %}"
        ',project AS (SELECT * FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}")) '
        "{% endif %}"
        "{% if pivot is defined and pivot == true %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, UPPER(`{{ tagname_column }}`) AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
        "{% for i in range(tag_names | length) %}"
        "'{{ tag_names[i] | upper }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
        "{% endfor %}"
        "{% else %}"
        ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, `{{ tagname_column }}` AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
        "{% for i in range(tag_names | length) %}"
        "'{{ tag_names[i] }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
        "{% endfor %}"
        "{% endif %}"
        '))) SELECT {% if to_json is defined and to_json == true %}{% if adaptive_linear_search %}to_json(named_struct(\'data\', struct(*), \'_TwaBoundarySearchIncomplete\', (SELECT max(BoundarySearchIncomplete) FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}"))), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% endif %}{% else %}*{% endif %}{% if adaptive_linear_search and not to_json %}, (SELECT max(BoundarySearchIncomplete) FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}")) AS _TwaBoundarySearchIncomplete{% endif %} FROM pivot ORDER BY `{{ timestamp_column }}` '
        "{% else %}"
        "{% if display_uom is defined and display_uom == true %}"
        'SELECT {% if to_json is defined and to_json == true %}{% if adaptive_linear_search %}to_json(named_struct(\'data\', struct(p.`EventTime`, p.`TagName`, p.`Value`, m.`UoM`), \'_TwaBoundarySearchIncomplete\', (SELECT max(BoundarySearchIncomplete) FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}"))), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}to_json(struct(p.`EventTime`, p.`TagName`, p.`Value`, m.`UoM`), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% endif %}{% else %}p.`EventTime`, p.`TagName`, p.`Value`, m.`UoM`{% endif %}{% if adaptive_linear_search and not to_json %}, (SELECT max(BoundarySearchIncomplete) FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}")) AS _TwaBoundarySearchIncomplete{% endif %} FROM project p '
        "LEFT OUTER JOIN "
        "{% if metadata_source is defined and metadata_source is not none %}"
        "`{{ metadata_source|lower }}` m ON p.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` m ON p.`{{ tagname_column }}` = m.`{{ tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
        "{% endif %}"
        "{% else%}"
        'SELECT {% if to_json is defined and to_json == true %}{% if adaptive_linear_search %}to_json(named_struct(\'data\', struct(*), \'_TwaBoundarySearchIncomplete\', (SELECT max(BoundarySearchIncomplete) FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}"))), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% endif %}{% else %}*{% endif %}{% if adaptive_linear_search and not to_json %}, (SELECT max(BoundarySearchIncomplete) FROM twa WHERE `{{ timestamp_column }}` BETWEEN to_timestamp("{{ start_datetime }}") AND to_timestamp("{{ end_datetime }}")) AS _TwaBoundarySearchIncomplete{% endif %} FROM project ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` '
        "{% endif %}"
        "{% endif %}"
        "{% if limit is defined and limit is not none %}"
        "LIMIT {{ limit }} "
        "{% endif %}"
        "{% if offset is defined and offset is not none %}"
        "OFFSET {{ offset }} "
        "{% endif %}"
    )

    time_weighted_average_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "source_metadata": parameters_dict.get("source_metadata", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "data_type": parameters_dict.get("data_type"),
        "start_date": parameters_dict["start_date"],
        "end_date": parameters_dict["end_date"],
        "start_datetime": parameters_dict["start_datetime"],
        "end_datetime": parameters_dict["end_datetime"],
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "time_interval_rate": parameters_dict["time_interval_rate"],
        "time_interval_unit": parameters_dict["time_interval_unit"],
        "window_length": parameters_dict["window_length"],
        "linear_window_length": (
            parameters_dict.get(
                "_linear_window_length",
                (
                    parameters_dict["window_length"]
                    if parameters_dict.get(
                        "window_length_was_provided", "window_length" in parameters_dict
                    )
                    else 7
                ),
            )
        ),
        "adaptive_linear_search": parameters_dict.get("adaptive_linear_search", False)
        and (
            parameters_dict["step"] == "false"
            or (
                parameters_dict["step"] == "metadata"
                and parameters_dict.get("step_was_provided", False)
            )
        ),
        "include_bad_data": parameters_dict["include_bad_data"],
        "step": parameters_dict["step"],
        "step_was_provided": parameters_dict.get(
            "step_was_provided", "step" in parameters_dict
        ),
        "pivot": parameters_dict.get("pivot", None),
        "display_uom": parameters_dict.get("display_uom", False),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "time_zone": parameters_dict["time_zone"],
        "range_join_seconds": parameters_dict["range_join_seconds"],
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "timestamp_column": parameters_dict.get("timestamp_column", "EventTime"),
        "include_status": (
            False
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else True
        ),
        "status_column": (
            "Status"
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else parameters_dict.get("status_column", "Status")
        ),
        "value_column": parameters_dict.get("value_column", "Value"),
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json": parameters_dict.get("to_json", False),
    }

    sql_template = Template(time_weighted_average_query)
    return sql_template.render(time_weighted_average_parameters)


def _circular_stats_query(parameters_dict: dict) -> str:
    circular_base_query = (
        'WITH raw_events AS (SELECT DISTINCT from_utc_timestamp(date_trunc("millisecond",`{{ timestamp_column }}`), "{{ time_zone }}") AS `{{ timestamp_column }}`, `{{ tagname_column }}`, {% if include_status is defined and include_status == true %} `{{ status_column }}`, {% else %} \'Good\' AS `Status`, {% endif %} `{{ value_column }}` FROM '
        "{% if source is defined and source is not none %}"
        "`{{ source|lower }}` "
        "{% else %}"
        "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_events_{{ data_type|lower }}` "
        "{% endif %}"
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        "WHERE `{{ timestamp_column }}` BETWEEN TO_TIMESTAMP(\"{{ start_date }}\") AND TO_TIMESTAMP(\"{{ end_date }}\") AND UPPER(`{{ tagname_column }}`) IN ('{{ tag_names | join('\\', \\'') | upper }}') "
        "{% else %}"
        "WHERE `{{ timestamp_column }}` BETWEEN TO_TIMESTAMP(\"{{ start_date }}\") AND TO_TIMESTAMP(\"{{ end_date }}\") AND `{{ tagname_column }}` IN ('{{ tag_names | join('\\', \\'') }}') "
        "{% endif %}"
        "{% if include_status is defined and include_status == true and include_bad_data is defined and include_bad_data == false %} AND `{{ status_column }}` <> 'Bad' {% endif %}) "
        "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
        ',date_array AS (SELECT DISTINCT EXPLODE(SEQUENCE(FROM_UTC_TIMESTAMP(TO_TIMESTAMP("{{ start_date }}"), "{{ time_zone }}"), FROM_UTC_TIMESTAMP(TO_TIMESTAMP("{{ end_date }}"), "{{ time_zone }}"), INTERVAL \'{{ time_interval_rate + \' \' + time_interval_unit }}\')) AS `{{ timestamp_column }}`, EXPLODE(ARRAY(`{{ tagname_column }}`)) AS `{{ tagname_column }}` FROM raw_events)  '
        "{% else %}"
        ",date_array AS (SELECT EXPLODE(SEQUENCE(FROM_UTC_TIMESTAMP(TO_TIMESTAMP(\"{{ start_date }}\"), \"{{ time_zone }}\"), FROM_UTC_TIMESTAMP(TO_TIMESTAMP(\"{{ end_date }}\"), \"{{ time_zone }}\"), INTERVAL '{{ time_interval_rate + ' ' + time_interval_unit }}')) AS `{{ timestamp_column }}`, EXPLODE(ARRAY('{{ tag_names | join('\\', \\'') }}')) AS `{{ tagname_column }}`) "
        "{% endif %}"
        ",window_events AS (SELECT COALESCE(a.`{{ tagname_column }}`, b.`{{ tagname_column }}`) AS `{{ tagname_column }}`, COALESCE(a.`{{ timestamp_column }}`, b.`{{ timestamp_column }}`) AS `{{ timestamp_column }}`, WINDOW(COALESCE(a.`{{ timestamp_column }}`, b.`{{ timestamp_column }}`), '{{ time_interval_rate + ' ' + time_interval_unit }}').START `Window{{ timestamp_column }}`, b.`{{ status_column }}`, b.`{{ value_column }}` FROM date_array a FULL OUTER JOIN raw_events b ON CAST(a.`{{ timestamp_column }}` AS LONG) = CAST(b.`{{ timestamp_column }}` AS LONG) AND a.`{{ tagname_column }}` = b.`{{ tagname_column }}`) "
        ",calculation_set_up AS (SELECT `{{ timestamp_column }}`, `Window{{ timestamp_column }}`, `{{ tagname_column }}`, `{{ value_column }}`, MOD(`{{ value_column }}` - {{ lower_bound }}, ({{ upper_bound }} - {{ lower_bound }}))*(2*pi()/({{ upper_bound }} - {{ lower_bound }})) AS `{{ value_column }}_in_Radians`, LAG(`{{ timestamp_column }}`) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}`) AS `Previous_{{ timestamp_column }}`, (unix_millis(`{{ timestamp_column }}`) - unix_millis(`Previous_{{ timestamp_column }}`)) / 86400000 AS Time_Difference, COS(`{{ value_column }}_in_Radians`) AS Cos_Value, SIN(`{{ value_column }}_in_Radians`) AS Sin_Value FROM window_events) "
        ",circular_average_calculations AS (SELECT `Window{{ timestamp_column }}`, `{{ tagname_column }}`, Time_Difference, AVG(Cos_Value) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS Average_Cos, AVG(Sin_Value) OVER (PARTITION BY `{{ tagname_column }}` ORDER BY `{{ timestamp_column }}` ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS Average_Sin, SQRT(POW(Average_Cos, 2) + POW(Average_Sin, 2)) AS Vector_Length, Average_Cos/Vector_Length AS Rescaled_Average_Cos, Average_Sin/Vector_Length AS Rescaled_Average_Sin, Time_Difference * Rescaled_Average_Cos AS Diff_Average_Cos, Time_Difference * Rescaled_Average_Sin AS Diff_Average_Sin FROM calculation_set_up) "
    )

    if parameters_dict["circular_function"] == "average":
        circular_stats_query = (
            f"{circular_base_query} "
            ",circular_average_results AS (SELECT `Window{{ timestamp_column }}` AS `{{ timestamp_column }}`, `{{ tagname_column }}`, sum(Diff_Average_Cos)/sum(Time_Difference) AS Cos_Time_Averages, sum(Diff_Average_Sin)/sum(Time_Difference) AS Sin_Time_Averages, array_min(array(1, sqrt(pow(Cos_Time_Averages, 2) + pow(Sin_Time_Averages, 2)))) AS R, mod(2*pi() + atan2(Sin_Time_Averages, Cos_Time_Averages), 2*pi()) AS Circular_Average_Value_in_Radians, (Circular_Average_Value_in_Radians * ({{ upper_bound }} - {{ lower_bound }})) / (2*pi())+ 0 AS Circular_Average_Value_in_Degrees FROM circular_average_calculations GROUP BY `{{ tagname_column }}`, `Window{{ timestamp_column }}`) "
            ",project AS (SELECT `{{ timestamp_column }}`, `{{ tagname_column }}`, Circular_Average_Value_in_Degrees AS `{{ value_column }}` FROM circular_average_results) "
            "{% if pivot is defined and pivot == true %}"
            "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
            ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, UPPER(`{{ tagname_column }}`) AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
            "{% for i in range(tag_names | length) %}"
            "'{{ tag_names[i] | upper }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
            "{% endfor %}"
            "{% else %}"
            ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, `{{ tagname_column }}` AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
            "{% for i in range(tag_names | length) %}"
            "'{{ tag_names[i] }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
            "{% endfor %}"
            "{% endif %}"
            '))) SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM pivot ORDER BY `{{ timestamp_column }}` '
            "{% else %}"
            "{% if display_uom is defined and display_uom == true %}"
            'SELECT {% if to_json is defined and to_json == true %}to_json(struct(p.*, m.`UoM`), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}p.*, m.`UoM`{% endif %} FROM project p '
            "LEFT OUTER JOIN "
            "{% if metadata_source is defined and metadata_source is not none %}"
            "{{ metadata_source|lower }} m ON p.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
            "{% else %}"
            "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` m ON p.`{{ tagname_column }}` = m.`{{ tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
            "{% endif %}"
            "{% else%}"
            'SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM project ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` '
            "{% endif %}"
            "{% endif %}"
            "{% if limit is defined and limit is not none %}"
            "LIMIT {{ limit }} "
            "{% endif %}"
            "{% if offset is defined and offset is not none %}"
            "OFFSET {{ offset }} "
            "{% endif %}"
        )
    elif parameters_dict["circular_function"] == "standard_deviation":
        circular_stats_query = (
            f"{circular_base_query} "
            ",circular_average_results AS (SELECT `Window{{ timestamp_column }}` AS `{{ timestamp_column }}`, `{{ tagname_column }}`, sum(Diff_Average_Cos)/sum(Time_Difference) AS Cos_Time_Averages, sum(Diff_Average_Sin)/sum(Time_Difference) AS Sin_Time_Averages, array_min(array(1, sqrt(pow(Cos_Time_Averages, 2) + pow(Sin_Time_Averages, 2)))) AS R, mod(2*pi() + atan2(Sin_Time_Averages, Cos_Time_Averages), 2*pi()) AS Circular_Average_Value_in_Radians, SQRT(-2*LN(R)) * ( {{ upper_bound }} - {{ lower_bound }}) / (2*PI()) AS Circular_Standard_Deviation FROM circular_average_calculations GROUP BY `{{ tagname_column }}`, `Window{{ timestamp_column }}`) "
            ",project AS (SELECT `{{ timestamp_column }}`, `{{ tagname_column }}`, Circular_Standard_Deviation AS `Value` FROM circular_average_results) "
            "{% if pivot is defined and pivot == true %}"
            "{% if case_insensitivity_tag_search is defined and case_insensitivity_tag_search == true %}"
            ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, UPPER(`{{ tagname_column }}`) AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
            "{% for i in range(tag_names | length) %}"
            "'{{ tag_names[i] | upper }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
            "{% endfor %}"
            "{% else %}"
            ",pivot AS (SELECT * FROM (SELECT `{{ timestamp_column }}`, `{{ value_column }}`, `{{ tagname_column }}` AS `{{ tagname_column }}` FROM project) PIVOT (FIRST(`{{ value_column }}`) FOR `{{ tagname_column }}` IN ("
            "{% for i in range(tag_names | length) %}"
            "'{{ tag_names[i] }}' AS `{{ tag_names[i] }}`{% if not loop.last %}, {% endif %}"
            "{% endfor %}"
            "{% endif %}"
            '))) SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM pivot ORDER BY `{{ timestamp_column }}` '
            "{% else %}"
            "{% if display_uom is defined and display_uom == true %}"
            'SELECT {% if to_json is defined and to_json == true %}to_json(struct(p.*, m.`UoM`), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}p.*, m.`UoM`{% endif %} FROM project p '
            "LEFT OUTER JOIN "
            "{% if metadata_source is defined and metadata_source is not none %}"
            "{{ metadata_source|lower }} m ON p.`{{ tagname_column }}` = m.`{{ metadata_tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
            "{% else %}"
            "`{{ business_unit|lower }}`.`sensors`.`{{ asset|lower }}_{{ data_security_level|lower }}_metadata` m ON p.`{{ tagname_column }}` = m.`{{ tagname_column }}` ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` "
            "{% endif %}"
            "{% else%}"
            'SELECT {% if to_json is defined and to_json == true %}to_json(struct(*), map("timestampFormat", "yyyy-MM-dd\'T\'HH:mm:ss.SSSSSSSSSXXX")) as Value{% else %}*{% endif %} FROM project ORDER BY `{{ tagname_column }}`, `{{ timestamp_column }}` '
            "{% endif %}"
            "{% endif %}"
            "{% if limit is defined and limit is not none %}"
            "LIMIT {{ limit }} "
            "{% endif %}"
            "{% if offset is defined and offset is not none %}"
            "OFFSET {{ offset }} "
            "{% endif %}"
        )

    circular_stats_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "data_type": parameters_dict.get("data_type"),
        "start_date": parameters_dict["start_date"],
        "end_date": parameters_dict["end_date"],
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "time_interval_rate": parameters_dict["time_interval_rate"],
        "time_interval_unit": parameters_dict["time_interval_unit"],
        "lower_bound": parameters_dict["lower_bound"],
        "upper_bound": parameters_dict["upper_bound"],
        "include_bad_data": parameters_dict["include_bad_data"],
        "time_zone": parameters_dict["time_zone"],
        "circular_function": parameters_dict["circular_function"],
        "pivot": parameters_dict.get("pivot", None),
        "display_uom": parameters_dict.get("display_uom", False),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "timestamp_column": parameters_dict.get("timestamp_column", "EventTime"),
        "include_status": (
            False
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else True
        ),
        "status_column": (
            "Status"
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else parameters_dict.get("status_column", "Status")
        ),
        "value_column": parameters_dict.get("value_column", "Value"),
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json": parameters_dict.get("to_json", False),
    }

    sql_template = Template(circular_stats_query)
    return sql_template.render(circular_stats_parameters)


def _summary_query(parameters_dict: dict) -> str:
    sql_query_list = []

    summary_parameters = {
        "source": parameters_dict.get("source", None),
        "metadata_source": parameters_dict.get("metadata_source", None),
        "business_unit": parameters_dict.get("business_unit"),
        "region": parameters_dict.get("region"),
        "asset": parameters_dict.get("asset"),
        "data_security_level": parameters_dict.get("data_security_level"),
        "data_type": parameters_dict.get("data_type"),
        "start_date": parameters_dict["start_date"],
        "end_date": parameters_dict["end_date"],
        "tag_names": list(dict.fromkeys(parameters_dict["tag_names"])),
        "include_bad_data": parameters_dict["include_bad_data"],
        "display_uom": parameters_dict.get("display_uom", False),
        "limit": parameters_dict.get("limit", None),
        "offset": parameters_dict.get("offset", None),
        "time_zone": parameters_dict["time_zone"],
        "tagname_column": parameters_dict.get("tagname_column", "TagName"),
        "timestamp_column": parameters_dict.get("timestamp_column", "EventTime"),
        "include_status": (
            False
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else True
        ),
        "status_column": (
            "Status"
            if "status_column" in parameters_dict
            and parameters_dict.get("status_column") is None
            else parameters_dict.get("status_column", "Status")
        ),
        "value_column": parameters_dict.get("value_column", "Value"),
        "case_insensitivity_tag_search": parameters_dict.get(
            "case_insensitivity_tag_search", False
        ),
        "metadata_tagname_column": parameters_dict.get(
            "metadata_tagname_column", "TagName"
        ),
        "metadata_uom_column": parameters_dict.get("metadata_uom_column", "UoM"),
        "to_json": parameters_dict.get("to_json", False),
    }

    summary_query = _build_summary_query(
        sql_query_name="summary",
        timestamp_column=summary_parameters["timestamp_column"],
        tagname_column=summary_parameters["tagname_column"],
        status_column=summary_parameters["status_column"],
        value_column=summary_parameters["value_column"],
        start_date=summary_parameters["start_date"],
        end_date=summary_parameters["end_date"],
        source=summary_parameters["source"],
        business_unit=summary_parameters["business_unit"],
        asset=summary_parameters["asset"],
        data_security_level=summary_parameters["data_security_level"],
        data_type=summary_parameters["data_type"],
        tag_names=summary_parameters["tag_names"],
        include_status=summary_parameters["include_status"],
        include_bad_data=summary_parameters["include_bad_data"],
        case_insensitivity_tag_search=summary_parameters[
            "case_insensitivity_tag_search"
        ],
    )

    sql_query_list.append({"query_name": "summary", "sql_query": summary_query})

    if summary_parameters["display_uom"] == True:
        uom_query = _build_uom_query(
            sql_query_list=sql_query_list,
            sql_query_name="uom",
            metadata_source=summary_parameters["metadata_source"],
            business_unit=summary_parameters["business_unit"],
            asset=summary_parameters["asset"],
            data_security_level=summary_parameters["data_security_level"],
            tagname_column=summary_parameters["tagname_column"],
            metadata_tagname_column=summary_parameters["metadata_tagname_column"],
            metadata_uom_column=summary_parameters["metadata_uom_column"],
        )
        sql_query_list.append({"query_name": "uom", "sql_query": uom_query})

    # Add output query
    output_query = _build_output_query(
        sql_query_list=sql_query_list,
        to_json=summary_parameters["to_json"],
        limit=summary_parameters["limit"],
        offset=summary_parameters["offset"],
    )
    sql_query_list.append({"query_name": "output", "sql_query": output_query})
    # Build final SQL using CTE statement builder
    sql_query = _build_sql_cte_statement(sql_query_list)

    return sql_query


def _query_builder(parameters_dict: dict, query_type: str) -> str:
    if "supress_warning" not in parameters_dict:
        logging.warning(
            "Please use the TimeSeriesQueryBuilder() to build time series queries."
        )

    if "tag_names" not in parameters_dict:
        parameters_dict["tag_names"] = []
    tagnames_deduplicated = list(
        dict.fromkeys(parameters_dict["tag_names"])
    )  # remove potential duplicates in tags
    parameters_dict["tag_names"] = tagnames_deduplicated.copy()

    if query_type == "sql":
        return _sql_query(parameters_dict)

    if query_type == "metadata":
        return _metadata_query(parameters_dict)

    if query_type == "latest":
        return _latest_query(parameters_dict)

    parameters_dict = _parse_dates(parameters_dict)

    if query_type == "interpolation_at_time":
        return _interpolation_at_time(parameters_dict)

    if query_type == "raw":
        return _raw_query(parameters_dict)

    if query_type == "resample":
        parameters_dict["range_join_seconds"] = _convert_to_seconds(
            parameters_dict["time_interval_rate"]
            + " "
            + parameters_dict["time_interval_unit"][0]
        )
        sample_prepared_query = _sample_query(parameters_dict)
        return sample_prepared_query

    if query_type == "interpolate":
        parameters_dict["range_join_seconds"] = _convert_to_seconds(
            parameters_dict["time_interval_rate"]
            + " "
            + parameters_dict["time_interval_unit"][0]
        )
        interpolate_prepared_query = _interpolation_query(parameters_dict)
        return interpolate_prepared_query

    if query_type == "plot":
        parameters_dict["range_join_seconds"] = _convert_to_seconds(
            parameters_dict["time_interval_rate"]
            + " "
            + parameters_dict["time_interval_unit"][0]
        )
        plot_prepared_query = _plot_query(parameters_dict)
        return plot_prepared_query

    if query_type == "time_weighted_average":
        parameters_dict["range_join_seconds"] = _convert_to_seconds(
            parameters_dict["time_interval_rate"]
            + " "
            + parameters_dict["time_interval_unit"][0]
        )
        return _time_weighted_average_query(parameters_dict)

    if query_type == "circular_average":
        parameters_dict["circular_function"] = "average"
        return _circular_stats_query(parameters_dict)

    if query_type == "circular_standard_deviation":
        parameters_dict["circular_function"] = "standard_deviation"
        return _circular_stats_query(parameters_dict)

    if query_type == "summary":
        return _summary_query(parameters_dict)
