import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from opentelemetry import context, trace

from agent.executors.local import job_metadata_path
from common.tracing import setup_default_tracing


def main(argv):
    parser = argparse.ArgumentParser(
        description=(
            "Emit an ehrql job's query data as telemetry."
            "Reads the job's log file, and converts the query timing to otel, and sends them out."
        )
    )
    parser.add_argument(
        "dataset", help="Temporary Honeycomb dataset to emit telemetry to."
    )
    parser.add_argument(
        "job", help="job to emit telemetry for. Either job id or path to job log dir."
    )
    args = parser.parse_args(argv)

    if os.path.isdir(args.job):
        log_dir = Path(args.job)
    else:
        log_dir = job_metadata_path(args.job).parent

    metadata_path = log_dir / "metadata.json"
    logfile_path = log_dir / "logs.txt"
    metadata = json.loads(metadata_path.read_text())

    assert "ehrql" in metadata["container_metadata"]["Config"]["Image"], (
        "Cowardly refusing to emit telemetry for non-ehrql job"
    )

    raw_lines = convert_ehrql_logs(logfile_path)

    logs = []
    for line in raw_lines:
        striped_line = line.strip()
        if not striped_line:  # pragma: nocover
            continue
        try:
            logs.append(json.loads(striped_line))
        except json.JSONDecodeError:
            print(f"bad json from ehrql: {striped_line}")

    # force our name to be used as dataset
    os.environ["OTEL_SERVICE_NAME"] = args.dataset
    # This script is designed to dump a whole job's worth of telemetry over a very short
    # time, so if we don't change some of the defaults we can end up overflowing the
    # queue and dropping spans
    # https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/#batch-span-processor
    os.environ["OTEL_BSP_MAX_QUEUE_SIZE"] = "102400"  # default is 2048
    os.environ["OTEL_BSP_EXPORT_TIMEOUT"] = "120000"  # default = 30000ms
    setup_default_tracing("agent")

    run(metadata, logs)


def run(metadata, queries):
    # get the start/end times from the docker container metadata
    container = metadata["container_metadata"]
    start_time_ns = docker_datestr_to_ns(container["State"]["StartedAt"])
    end_time_ns = docker_datestr_to_ns(container["State"]["FinishedAt"])
    operation = "ehrql." + container["Args"][0]  # e.g. 'ehrql.generate-dataset'
    attrs = get_attrs(metadata)
    trace_queries(queries, operation, start_time_ns, end_time_ns, attrs)


def trace_queries(queries, span_name, start_time_ns, end_time_ns, attrs):
    tracer = trace.get_tracer("queries")

    root = tracer.start_span(
        span_name, context={}, start_time=start_time_ns, attributes=attrs
    )

    # Set it as the active span
    ctx = trace.set_span_in_context(root)
    token = context.attach(ctx)

    # Some records (e.g. measures iterations) have an id, and are followed by records
    # with a matching parent_id; track them so we can nest the children inside the
    # parent spans. Records without a (known) parent are nested inside the root span.
    spans_by_id = {}
    for query in queries:
        parent = spans_by_id.get(query.get("parent_id"))
        span = emit(tracer, attrs, query, end_time_ns, parent)
        if query.get("id"):
            spans_by_id[query["id"]] = span

    root.end(end_time=end_time_ns)
    context.detach(token)


def docker_datestr_to_ns(ts):
    # Docker timestamps have ns precision and a Z. We strip the Z and reduce to
    # ms precision, as strptime can't handle either
    return int(
        datetime.strptime(ts[0:-4], "%Y-%m-%dT%H:%M:%S.%f")
        .replace(tzinfo=UTC)
        .timestamp()
        * 1_000_000_000
    )


def convert_ehrql_logs(logfile_path):  # pragma: nocover
    process = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--interactive",
            "ghcr.io/opensafely-core/ehrql:v1",
            "/app/scripts/parse_logs.py",
        ],
        input=logfile_path.read_text(),
        capture_output=True,
        text=True,
        check=True,
    )

    return process.stdout.splitlines()


def get_attrs(metadata):
    container = metadata["container_metadata"]
    return {
        "job.id": metadata["job_definition_id"],
        "task.id": metadata["task_id"],
        "job.exit_code": metadata["exit_code"],
        "job.oom_killed": metadata["oom_killed"],
        "job.cancelled": metadata["cancelled"],
        "job.workspace": container["Config"]["Labels"]["workspace"],
        "job.action": container["Config"]["Labels"]["action"],
        "job.run_command": " ".join(container["Args"]),
        # older metadata.json do not have job_metrics
        "job.cpu_peak": metadata["job_metrics"].get("cpu_peak", 0),
        "job.cpu_mean": metadata["job_metrics"].get("cpu_mean", 0),
        "job.mem_mb_peak": metadata["job_metrics"].get("mem_mb_peak", 0),
        "job.mem_mb_mean": metadata["job_metrics"].get("mem_mb_mean", 0),
    }


def emit(tracer, job_attrs, query, end_time_ns, parent=None):
    name = query["name"]
    start_time_ns = docker_datestr_to_ns(query["start"])
    if query["end"]:
        end_time_ns = docker_datestr_to_ns(query["end"])
    attrs = job_attrs | query["attributes"]
    # With no parent, the span is created in the current context (i.e. the root span)
    ctx = trace.set_span_in_context(parent) if parent else None
    span = tracer.start_span(
        name, context=ctx, start_time=start_time_ns, attributes=attrs
    )
    for event in query.get("events", ()):
        span.add_event(
            event["name"],
            timestamp=docker_datestr_to_ns(event["timestamp"]),
            attributes=event["attributes"],
        )
    span.end(end_time_ns)
    return span


if __name__ == "__main__":
    main(sys.argv[1:])
