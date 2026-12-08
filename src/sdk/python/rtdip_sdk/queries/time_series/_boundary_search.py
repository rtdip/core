import json

import pandas as pd


def extract_boundary_search_status(result, marker_column):
    if isinstance(result, pd.DataFrame):
        if marker_column in result.columns:
            incomplete = (
                pd.to_numeric(result[marker_column], errors="coerce")
                .fillna(0)
                .gt(0)
                .any()
            )
            return result.drop(columns=[marker_column]), bool(incomplete)

        if "Value" not in result.columns:
            return result, False

        values = result["Value"].tolist()
        decoded = [_decode_envelope(value, marker_column) for value in values]
        if not any(found_marker for _, found_marker, _ in decoded):
            return result, False

        cleaned = result.copy()
        cleaned["Value"] = [value for value, _, _ in decoded]
        return cleaned, any(incomplete for _, _, incomplete in decoded)

    if not isinstance(result, dict) or not result.get("data"):
        return result, False

    rows = json.loads(f"[{result['data']}]")
    decoded_rows = [_decode_envelope(row, marker_column) for row in rows]
    if not any(found_marker for _, found_marker, _ in decoded_rows):
        return result, False

    cleaned = result.copy()
    row_values = [value for value, _, _ in decoded_rows]
    cleaned["data"] = ",".join(
        json.dumps(value, separators=(",", ":")) for value in row_values
    )
    cleaned["sample_row"] = (
        json.dumps(row_values[0], separators=(",", ":")) if row_values else None
    )
    return cleaned, any(incomplete for _, _, incomplete in decoded_rows)


def _decode_envelope(value, marker_column):
    was_string = isinstance(value, str)
    try:
        row = json.loads(value) if was_string else value
    except (TypeError, ValueError):
        return value, False, False

    if not isinstance(row, dict) or marker_column not in row:
        return value, False, False

    incomplete = bool(
        pd.to_numeric(pd.Series([row.pop(marker_column)]), errors="coerce")
        .fillna(0)
        .gt(0)
        .iloc[0]
    )
    row = row.pop("data", row)
    cleaned = json.dumps(row, separators=(",", ":")) if was_string else row
    return cleaned, True, incomplete


def build_boundary_probe(parameters_dict, window_length, calendar_day_bounds=False):
    """Find usable boundary events without calculating interpolated values.

    Interpolation searches whole calendar days; TWA uses exact timestamp bounds.
    """
    start_date = parameters_dict["start_date"]
    end_date = parameters_dict["end_date"]
    tagname_column = parameters_dict.get("tagname_column", "TagName")
    timestamp_column = parameters_dict.get("timestamp_column", "EventTime")
    status_column = parameters_dict.get("status_column") or "Status"
    value_column = parameters_dict.get("value_column", "Value")
    tag_names = list(dict.fromkeys(parameters_dict["tag_names"]))
    case_insensitive = parameters_dict.get("case_insensitivity_tag_search", False)

    if parameters_dict.get("source"):
        source_table = f"`{parameters_dict['source'].lower()}`"
    else:
        source_table = (
            f"`{parameters_dict['business_unit'].lower()}`.`sensors`.`"
            f"{parameters_dict['asset'].lower()}_{parameters_dict['data_security_level'].lower()}"
            f"_events_{parameters_dict['data_type'].lower()}`"
        )

    quoted_tags = "', '".join(
        tag.upper() if case_insensitive else tag for tag in tag_names
    )
    if case_insensitive:
        tag_filter = f"UPPER(`{tagname_column}`) IN ('{quoted_tags}')"
    else:
        tag_filter = f"`{tagname_column}` IN ('{quoted_tags}')"

    def side_filter(key):
        side_tags = parameters_dict.get(key)
        if side_tags is None:
            return ""
        if not side_tags:
            return " AND false"
        quoted_side_tags = "', '".join(
            tag.upper() if case_insensitive else tag for tag in side_tags
        )
        column = (
            f"UPPER(`{tagname_column}`)" if case_insensitive else f"`{tagname_column}`"
        )
        return f" AND {column} IN ('{quoted_side_tags}')"

    include_status = parameters_dict.get("status_column", "Status") is not None
    good_status = f"s.`{status_column}` <> 'Bad'" if include_status else "true"
    bad_filter = (
        f" AND `{status_column}` <> 'Bad'"
        if include_status and not parameters_dict.get("include_bad_data", False)
        else ""
    )

    step = parameters_dict["step"]
    requested_source = (
        f"(SELECT explode(array('{quoted_tags}')) AS `{tagname_column}`) requested"
    )
    step_column = "false"
    if step == "metadata":
        metadata_source = parameters_dict.get("metadata_source")
        if metadata_source:
            metadata_table = metadata_source.lower()
        else:
            metadata_table = (
                f"`{parameters_dict['business_unit'].lower()}`.`sensors`.`"
                f"{parameters_dict['asset'].lower()}_{parameters_dict['data_security_level'].lower()}_metadata`"
            )
        metadata_tagname_column = parameters_dict.get(
            "metadata_tagname_column", "TagName"
        )
        metadata_join = (
            f"UPPER(m.`{metadata_tagname_column}`) = UPPER(requested.`{tagname_column}`)"
            if case_insensitive
            else f"m.`{metadata_tagname_column}` = requested.`{tagname_column}`"
        )
        requested_source += f" LEFT JOIN {metadata_table} m ON {metadata_join}"
        step_column = "IFNULL(m.Step, false)"

    event_join = (
        f"UPPER(s.`{tagname_column}`) = UPPER(requested.`{tagname_column}`)"
        if case_insensitive
        else f"s.`{tagname_column}` = requested.`{tagname_column}`"
    )
    actual_boundary_flags = ""
    if step == "metadata":
        actual_boundary_flags = (
            f"MAX(CASE WHEN s.`{timestamp_column}` <= to_timestamp('{start_date}') AND {good_status} AND s.`{value_column}` IS NOT NULL THEN 1 ELSE 0 END) AS HasPreviousEvent, "
            f"MAX(CASE WHEN s.`{timestamp_column}` >= to_timestamp('{end_date}') AND {good_status} AND s.`{value_column}` IS NOT NULL THEN 1 ELSE 0 END) AS HasNextEvent, "
            f"MAX(CASE WHEN {step_column} THEN 1 ELSE 0 END) AS IsStep, "
        )
        if calendar_day_bounds:
            actual_boundary_flags += (
                f"MAX(CASE WHEN NOT {step_column} THEN 1 ELSE 0 END) AS HasLinear, "
            )
    elif calendar_day_bounds:
        actual_boundary_flags = "1 AS HasLinear, "
    if calendar_day_bounds:
        previous_start = f"to_timestamp(date_sub(to_date(to_timestamp('{start_date}')), {window_length}))"
        next_end = f"to_timestamp(date_add(to_date(to_timestamp('{end_date}')), {window_length + 1}))"
        next_comparison = f"< {next_end}"
    else:
        previous_start = (
            f"timestampadd(day, -{window_length}, to_timestamp('{start_date}'))"
        )
        next_comparison = (
            f"<= timestampadd(day, {window_length}, to_timestamp('{end_date}'))"
        )
    probe_query = (
        f"SELECT requested.`{tagname_column}` AS `{tagname_column}`, "
        f"{actual_boundary_flags}"
        f"MAX(CASE WHEN {step_column} OR (s.`{timestamp_column}` <= to_timestamp('{start_date}') AND {good_status} AND s.`{value_column}` IS NOT NULL) THEN 1 ELSE 0 END) AS HasPrevious, "
        f"MAX(CASE WHEN {step_column} OR (s.`{timestamp_column}` >= to_timestamp('{end_date}') AND {good_status} AND s.`{value_column}` IS NOT NULL) THEN 1 ELSE 0 END) AS HasNext "
        f"FROM {requested_source} LEFT JOIN (SELECT * FROM {source_table} WHERE {tag_filter} "
        f"AND ((`{timestamp_column}` >= {previous_start} "
        f"AND `{timestamp_column}` <= to_timestamp('{start_date}'){side_filter('_boundary_previous_tags')}) "
        f"OR (`{timestamp_column}` >= to_timestamp('{end_date}') "
        f"AND `{timestamp_column}` {next_comparison}{side_filter('_boundary_next_tags')})){bad_filter}) s "
        f"ON {event_join} GROUP BY requested.`{tagname_column}`"
    )
    if parameters_dict.get("to_json", False):
        return f"SELECT to_json(struct(*)) AS Value FROM ({probe_query}) probe"
    return probe_query


def probe_is_incomplete(result):
    if isinstance(result, pd.DataFrame):
        if (
            result.empty
            or "HasPrevious" not in result.columns
            or "HasNext" not in result.columns
        ):
            return True
        return not (
            pd.to_numeric(result["HasPrevious"], errors="coerce").fillna(0).gt(0).all()
            and pd.to_numeric(result["HasNext"], errors="coerce").fillna(0).gt(0).all()
        )

    if isinstance(result, dict) and result.get("data"):
        try:
            rows = json.loads(f"[{result['data']}]")
        except (TypeError, json.JSONDecodeError):
            return True
        if not rows:
            return True
        return not (
            all(row.get("HasPrevious") == 1 for row in rows)
            and all(row.get("HasNext") == 1 for row in rows)
        )

    return True


def unresolved_probe_tags(result, tag_names, tagname_column, case_insensitive):
    if isinstance(result, pd.DataFrame):
        rows = result.to_dict("records")
    elif isinstance(result, dict) and result.get("data"):
        try:
            rows = json.loads(f"[{result['data']}]")
        except (TypeError, json.JSONDecodeError):
            return tag_names
    else:
        return tag_names

    if not rows or any(
        not isinstance(row, dict)
        or tagname_column not in row
        or "HasPrevious" not in row
        or "HasNext" not in row
        for row in rows
    ):
        return tag_names if probe_is_incomplete(result) else []

    complete = {
        str(row[tagname_column]).upper() if case_insensitive else row[tagname_column]
        for row in rows
        if row["HasPrevious"] == 1 and row["HasNext"] == 1
    }
    return [
        tag
        for tag in tag_names
        if (tag.upper() if case_insensitive else tag) not in complete
    ]


def probe_boundary_flags(
    result, tagname_column, case_insensitive, include_linear=False
):
    if isinstance(result, pd.DataFrame):
        rows = result.to_dict("records")
    elif isinstance(result, dict) and result.get("data"):
        try:
            rows = json.loads(f"[{result['data']}]")
        except (TypeError, json.JSONDecodeError):
            return {}
    else:
        return {}
    return {
        str(row[tagname_column]).upper() if case_insensitive else row[tagname_column]: (
            (
                row.get("HasPreviousEvent", row["HasPrevious"]) == 1,
                row.get("HasNextEvent", row["HasNext"]) == 1,
                row.get("IsStep", 0) == 1,
            )
            + ((row["HasLinear"] == 1,) if include_linear else ())
        )
        for row in rows
        if isinstance(row, dict)
        and tagname_column in row
        and "HasPrevious" in row
        and "HasNext" in row
        and (not include_linear or "HasLinear" in row)
    }
