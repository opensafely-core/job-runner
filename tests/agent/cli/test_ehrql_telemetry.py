import json

import pytest

from agent.cli import ehrql_telemetry
from agent.executors import local
from tests.conftest import get_trace


def metadata(jobid="job_id"):
    """Minimal metadata.json contents needed for telemetry"""
    return {
        "job_definition_id": jobid,
        "task_id": "task_id",
        "exit_code": "0",
        "oom_killed": False,
        "cancelled": False,
        "error": False,
        "workspace": "workspace",
        "job_metrics": {
            "cpu_peak": 0,
            "cpu_mean": 0,
            "mem_mb_peak": 0,
            "mem_mb_mean": 0,
        },
        "container_metadata": {
            "State": {
                "StartedAt": "2025-07-02T10:23:45.123456789Z",
                "FinishedAt": "2025-07-02T12:23:45.123456789Z",
            },
            "Args": ["foo", "bar"],
            "Config": {
                "Image": "ghcr.io/opensafely-core/ehrql:v1",
                "Labels": {"action": "action", "workspace": "workspace"},
            },
        },
    }


def logdata(name="name", start=None, end=None, events=None, **kwargs):
    """Minimal log data"""
    return {
        "name": name,
        "start": start or "2025-07-02T10:23:45.123456789Z",
        "end": end or "2025-07-02T12:23:45.123456789Z",
        "attributes": kwargs,
        **({"events": events} if events else {}),
    }


def set_logs(monkeypatch, lines):
    monkeypatch.setattr(ehrql_telemetry, "convert_ehrql_logs", lambda _: lines)


def test_ehrql_telemetry_run():
    meta = metadata()
    log = logdata(test=True)
    ehrql_telemetry.run(meta, [log])
    spans = get_trace()
    assert spans[0].name == log["name"]
    assert spans[0].start_time == ehrql_telemetry.docker_datestr_to_ns(log["start"])
    assert spans[0].end_time == ehrql_telemetry.docker_datestr_to_ns(log["end"])
    assert spans[0].attributes["test"]

    assert spans[1].name == "ehrql.foo"

    attrs = ehrql_telemetry.get_attrs(meta)
    for span in spans:
        for k, v in attrs.items():
            assert span.attributes[k] == v


def test_ehrql_telemetry_run_no_end_timestamp():
    meta = metadata()
    log = logdata(test=True)
    log["end"] = None
    ehrql_telemetry.run(meta, [log])
    spans = get_trace()
    assert spans[0].name == log["name"]
    assert spans[0].start_time == ehrql_telemetry.docker_datestr_to_ns(log["start"])
    assert spans[0].end_time == ehrql_telemetry.docker_datestr_to_ns(
        meta["container_metadata"]["State"]["FinishedAt"]
    )
    assert spans[0].attributes["test"]

    assert spans[1].name == "ehrql.foo"

    attrs = ehrql_telemetry.get_attrs(meta)
    for span in spans:
        for k, v in attrs.items():
            assert span.attributes[k] == v


def test_ehrql_telemetry_run_with_events():
    meta = metadata()
    exc_event = {
        "name": "exception",
        "timestamp": "2025-09-08T16:41:37.837685167Z",
        "attributes": {
            "exception.type": "pymssql._mssql.MSSQLDatabaseException",
            "exception.message": "(20047, b'DBPROCESS is dead or not enabled')",
            "exception.stacktrace": " ... full stacktrace as text ... ",
        },
    }
    log = logdata(test=True, events=[exc_event])
    ehrql_telemetry.run(meta, [log])
    spans = get_trace()
    assert len(spans[0].events) == 1
    assert len(spans[1].events) == 0

    event = spans[0].events[0]
    assert event.name == exc_event["name"]
    assert event.timestamp == ehrql_telemetry.docker_datestr_to_ns(
        exc_event["timestamp"]
    )
    assert event.attributes == exc_event["attributes"]


def test_ehrql_telemetry_run_with_nested_spans():
    meta = metadata()
    logs = [
        logdata(name="compile"),
        {**logdata(name="iteration_1"), "id": "iteration.1"},
        {**logdata(name="query_1"), "parent_id": "iteration.1"},
        {**logdata(name="fetch_1"), "parent_id": "iteration.1"},
        {**logdata(name="iteration_2"), "id": "iteration.2"},
        {**logdata(name="query_2"), "parent_id": "iteration.2"},
        # a parent_id with no matching record falls back to the root span
        {**logdata(name="orphan"), "parent_id": "iteration.3"},
    ]
    ehrql_telemetry.run(meta, logs)
    span_names = {span.name: span for span in get_trace()}
    assert len(span_names) == 8

    root = span_names["ehrql.foo"]
    assert root.parent is None

    # root spans
    for name in ["compile", "iteration_1", "iteration_2", "orphan"]:
        assert span_names[name].parent.span_id == root.context.span_id
    # iteration_1 spans
    for name in ["query_1", "fetch_1"]:
        assert (
            span_names[name].parent.span_id == span_names["iteration_1"].context.span_id
        )
    # iteration_2 span
    assert span_names[name].parent.span_id == span_names["iteration_2"].context.span_id


def test_ehrql_telemetry_main_with_dir(tmp_path, monkeypatch):
    metadata_path = tmp_path / "metadata.json"
    metadata_path.write_text(json.dumps(metadata()))
    set_logs(
        monkeypatch,
        [
            json.dumps(logdata(name="first")),
            json.dumps(logdata(name="second")),
        ],
    )

    ehrql_telemetry.main(["dataset", str(tmp_path)])
    spans = get_trace()
    assert spans[0].name == "first"
    assert spans[1].name == "second"
    assert spans[2].name == "ehrql.foo"


def test_ehrql_telemetry_main_with_id(monkeypatch, tmp_path):
    monkeypatch.setattr(local.config, "JOB_LOG_DIR", tmp_path)
    job_id = "1234"
    meta = metadata(job_id)
    logdir = tmp_path / "2026-06" / f"os-job-{job_id}"
    logdir.mkdir(parents=True)

    metadata_path = logdir / "metadata.json"
    metadata_path.write_text(json.dumps(meta))
    set_logs(
        monkeypatch,
        [
            json.dumps(logdata(name="first")),
            json.dumps(logdata(name="second")),
        ],
    )

    ehrql_telemetry.main(["dataset", job_id])
    spans = get_trace()
    assert spans[0].name == "first"
    assert spans[1].name == "second"
    assert spans[2].name == "ehrql.foo"


def test_ehrql_telemetry_main_bad_json_line(tmp_path, monkeypatch):
    metadata_path = tmp_path / "metadata.json"
    metadata_path.write_text(json.dumps(metadata()))
    set_logs(
        monkeypatch,
        [
            json.dumps(logdata(name="first")),
            "{[}",
            "",
            json.dumps(logdata(name="second")),
        ],
    )

    ehrql_telemetry.main(["dataset", str(tmp_path)])
    spans = get_trace()
    assert spans[0].name == "first"
    assert spans[1].name == "second"
    assert spans[2].name == "ehrql.foo"


def test_ehrql_telemetry_main_non_ehrql_job(tmp_path):
    metadata_path = tmp_path / "metadata.json"
    meta = metadata()
    meta["container_metadata"]["Config"]["Image"] = "something else"
    metadata_path.write_text(json.dumps(meta))

    with pytest.raises(AssertionError, match="non-ehrql"):
        ehrql_telemetry.main(["dataset", str(tmp_path)])


ehrql_dataset_log = """
2025-07-01T16:56:30.687958737Z [info   ] Compiling dataset definition from analysis/dataset_definition/dataset_definition_vax.py
2025-07-01T16:56:46.227330349Z [info   ] Generating dataset
2025-07-01T16:57:00.993809188Z [info   ] Running query 001 / 331
2025-07-01T16:57:00.995883302Z [info   ] SQL:
2025-07-01T16:57:00.995931727Z           SELECT * INTO [#tmp_1] FROM (SELECT patients.patient_id AS patient_id
2025-07-01T16:57:00.995952045Z           FROM (
2025-07-01T16:57:00.995970602Z                       SELECT
2025-07-01T16:57:00.995988488Z                           Patient_ID as patient_id,
2025-07-01T16:57:00.996005352Z                           DateOfBirth as date_of_birth,
2025-07-01T16:57:00.996023614Z                           CASE
2025-07-01T16:57:00.996043264Z                               WHEN Sex = 'M' THEN 'male' COLLATE Latin1_General_CI_AS
2025-07-01T16:57:00.996061649Z                               WHEN Sex = 'F' THEN 'female' COLLATE Latin1_General_CI_AS
2025-07-01T16:57:00.996210794Z                               WHEN Sex = 'I' THEN 'intersex' COLLATE Latin1_General_CI_AS
2025-07-01T16:57:00.996234454Z                               ELSE 'unknown' COLLATE Latin1_General_CI_AS
2025-07-01T16:57:00.996252317Z                           END AS sex,
2025-07-01T16:57:00.996265184Z                           NULLIF(DateOfDeath, '99991231') AS date_of_death
2025-07-01T16:57:00.996277761Z                       FROM Patient
2025-07-01T16:57:00.996290041Z                   ) AS patients UNION SELECT [PatientsWithTypeOneDissent].[Patient_ID] AS patient_id
2025-07-01T16:57:00.996302988Z           FROM [PatientsWithTypeOneDissent]) AS anon_1
2025-07-01T16:57:01.010057734Z [info   ] scans logical physical read_ahead lob_logical lob_physical lob_read_ahead table
2025-07-01T16:57:01.010114642Z           1     0       0        0          0           0            0              PatientsWithTypeOneDissent
2025-07-01T16:57:01.010136538Z           1     0       0        0          0           0            0              Patient
2025-07-01T16:57:01.010240821Z [info   ] 0 seconds: exec_cpu_ms=3 exec_elapsed_ms=3 exec_cpu_ratio=1.0 parse_cpu_ms=0 parse_elapsed_ms=0 query_id=query 001 / 331
"""

ehrql_measures_log_old = """
2026-12-03T15:00:00.000000000Z [info   ] Compiling measure definitions from measures.py
2026-12-03T15:00:01.000000000Z [info   ] Generating measures data
2026-12-03T15:00:02.000000000Z [info   ] Running query 001 / 002
2026-12-03T15:00:03.000000000Z [info   ] SQL:
2026-12-03T15:00:04.000000000Z           CREATE TABLE #tmp_1 (patient_id BIGINT)
2026-12-03T15:00:05.000000000Z [info   ] Finished running query 001 / 002 (duration=0.01)
2026-12-03T15:00:05.000000000Z
2026-12-03T15:00:05.000000000Z
2026-12-03T15:00:06.000000000Z [info   ] Running query 001 / 002
2026-12-03T15:00:07.000000000Z [info   ] SQL:
2026-12-03T15:00:08.000000000Z           CREATE TABLE #tmp_2 (patient_id BIGINT)
2026-12-03T15:00:09.000000000Z [info   ] Finished running query 001 / 002 (duration=0.01)
"""

ehrql_measures_log_new = """
2025-07-01T16:56:30.687958737Z [info   ] Compiling measure definitions from measures.py
2025-07-01T16:56:55.687958737Z [info   ] Generating measures data
2025-07-01T16:57:00.687958737Z [info   ] Calculating measures: 2 measure group(s); 2 total iterations
2025-07-01T16:57:01.687958737Z [info   ] Starting iteration 1 / 2; group 1 / 2; interval 1 / 1; start 2020-01-01; end 2020-01-31
2025-07-01T16:57:02.687958737Z [info   ] Running query 001 / 002
2025-07-01T16:57:03.687958737Z [info   ] SQL:
2025-07-01T16:57:03.687958737Z           CREATE TABLE #tmp_1 (patient_id BIGINT)
2025-07-01T16:57:04.687958737Z [info   ] Finished running query 001 / 002 (duration=0.01)
2025-07-01T16:57:04.687958737Z
2025-07-01T16:57:04.687958737Z
2025-07-01T16:57:05.687958737Z [info   ] Fetching results from query 002 / 002
2025-07-01T16:57:06.687958737Z [info   ] SQL:
2025-07-01T16:57:06.687958737Z           SELECT sum(#tmp_1.column_0) AS den FROM #tmp_1
2025-07-01T16:57:07.687958737Z [info   ] Finished fetching results from query 002 / 002 (duration=0.01)
2025-07-01T16:57:07.687958737Z
2025-07-01T16:57:07.687958737Z
2025-07-01T16:57:08.687958737Z [info   ] Finished iteration 1 / 2; group 1 / 2; interval 1 / 1; start 2020-01-01; end 2020-01-31; total time 13.0s
2025-07-01T16:57:09.687958737Z [info   ] Projected completion: 2026-12-03T15:00:30+00:00
2025-07-01T16:57:09.687958737Z
2025-07-01T16:57:09.687958737Z
2025-07-01T16:57:10.687958737Z [info   ] Starting iteration 2 / 2; group 2 / 2; interval 1 / 1; start 2020-01-01; end 2020-01-31
2025-07-01T16:57:11.687958737Z [info   ] Running query 001 / 002
2025-07-01T16:57:12.687958737Z [info   ] SQL:
2025-07-01T16:57:12.687958737Z           CREATE TABLE #tmp_2 (patient_id BIGINT)
2025-07-01T16:57:13.687958737Z [info   ] Finished running query 001 / 002 (duration=0.01)
2025-07-01T16:57:13.687958737Z
2025-07-01T16:57:13.687958737Z
2025-07-01T16:57:14.687958737Z [info   ] Fetching results from query 002 / 002
2025-07-01T16:57:15.687958737Z [info   ] SQL:
2025-07-01T16:57:15.687958737Z           SELECT sum(#tmp_2.column_0) AS den FROM #tmp_2
2025-07-01T16:57:16.687958737Z [info   ] Finished fetching results from query 002 / 002 (duration=0.01)
2025-07-01T16:57:16.687958737Z
2025-07-01T16:57:16.687958737Z
2025-07-01T16:57:17.687958737Z [info   ] Finished iteration 2 / 2; group 2 / 2; interval 1 / 1; start 2020-01-01; end 2020-01-31; total time 13.0s
"""


# this is not run by CI by default, as it is slow and brittle, hence the no-cover
# run manually with just test -o python_functions=manual_test
def manual_test_convert_ehrql_logs(tmp_path):  # pragma: nocover
    dataset_logfile = tmp_path / "dataset_logs.txt"
    dataset_logfile.write_text(ehrql_dataset_log)

    lines = ehrql_telemetry.convert_ehrql_logs(dataset_logfile)
    assert len(lines) == 2
    data = [json.loads(line) for line in lines]
    assert data[0]["name"] == "compile"
    assert data[1]["name"] == "select_into"

    for line_data in data:
        assert "start" in line_data
        assert "end" in line_data
        assert "attributes" in line_data

    old_measures_logfile = tmp_path / "measures_logs.txt"
    old_measures_logfile.write_text(ehrql_measures_log_old)

    lines = ehrql_telemetry.convert_ehrql_logs(old_measures_logfile)
    assert len(lines) == 3
    data = [json.loads(line) for line in lines]
    assert data[0]["name"] == "compile"
    assert data[1]["name"] == "create_table"
    assert data[2]["name"] == "create_table"

    for line_data in data:
        assert "start" in line_data
        assert "end" in line_data
        assert "attributes" in line_data

    measures_logfile = tmp_path / "measures_logs.txt"
    measures_logfile.write_text(ehrql_measures_log_new)

    lines = ehrql_telemetry.convert_ehrql_logs(measures_logfile)
    assert len(lines) == 7
    data = [json.loads(line) for line in lines]
    # Each iteration is emitted before the queries run within it, which
    # reference it by parent_id
    assert [(d["name"], d.get("id"), d.get("parent_id")) for d in data] == [
        ("compile", None, None),
        ("measures_iteration", "iteration.1", None),
        ("create_table", None, "iteration.1"),
        ("fetch", None, "iteration.1"),
        ("measures_iteration", "iteration.2", None),
        ("create_table", None, "iteration.2"),
        ("fetch", None, "iteration.2"),
    ]

    for line_data in data:
        assert "start" in line_data
        assert "end" in line_data
        assert "attributes" in line_data
