"""Exercise a linked pipeline through its HTTP input and file output connectors."""

from contextlib import ExitStack
from decimal import Decimal
import json
from pathlib import Path
import subprocess
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
import uuid


DEFAULT_REPLAY_CLOCK = "2024-07-16T00:00:00Z"


def read_records(text):
    return json.loads(text, parse_float=Decimal)


def read_steps(fixture):
    steps = read_records(fixture.read_bytes())
    if not steps or not any(rows for step in steps for rows in step["expected"].values()):
        raise ValueError("A replay must exercise at least one observable output change")
    return steps


def record_json(value):
    """Keep decimal digits and JSON types intact in inputs, transcripts and comparisons."""
    if isinstance(value, dict):
        return "{" + ",".join(json.dumps(k) + ":" + record_json(value[k]) for k in sorted(value)) + "}"
    if isinstance(value, list):
        return "[" + ",".join(map(record_json, value)) + "]"
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Non-finite JSON decimal")
        if value.is_zero():
            return "0"
        # Avoid Decimal.normalize(), which rounds to the current context's precision.
        number = format(value, "f")
        return (number.rstrip("0").rstrip(".") or "0") if "." in number else number
    return json.dumps(value, allow_nan=False)


def checked_rows(rows, columns):
    if columns is not None:
        if not isinstance(columns, list) or not columns or not all(isinstance(c, str) for c in columns):
            raise ValueError("expected_columns must list one or more column names for each selected view")
        projected = []
        for update in rows:
            [(operation, record)] = update.items()
            projected.append({operation: {column: record[column] for column in columns}})
        rows = projected
    return sorted(rows, key=record_json)


def check_step(index, step, rows, names):
    columns = step.get("expected_columns", {})
    if set(columns) - step["expected"].keys():
        raise ValueError(f"Replay step {index} selects columns for a view without expected updates")
    if set(rows) != set(names):
        raise ValueError(f"Replay step {index} produced different output views")
    for name in names:
        actual = checked_rows(rows[name], columns.get(name))
        expected = checked_rows(step["expected"].get(name, []), None)
        if record_json(actual) != record_json(expected):
            raise ValueError(f"Replay step {index} for {name} produced {actual}, expected {expected}")


def replay(executable, fixture, directory, timeout=120, clock=DEFAULT_REPLAY_CLOCK, *, schema=None,
           configure=None, engine_args=()):
    if timeout <= 0:
        raise ValueError("Pipeline replay timeout must be positive")
    directory.mkdir()
    steps = read_steps(fixture)
    names = sorted({name for step in steps for name in step["expected"]})
    # The fixture uses public schema names. The connector API accepts SQL names,
    # including the surrounding quotes for case-sensitive relations.
    def stream_names(direction):
        return {r["name"]: f'"{r["name"]}"' for r in (schema or {}).get(direction, [])
                if r["case_sensitive"]}

    input_names = stream_names("inputs")
    output_names = stream_names("outputs")
    paths = {name: directory / f"output-{i}.jsonl" for i, name in enumerate(names)}
    outputs = {
        f"out-{i}": {"stream": output_names.get(name, name),
                     "transport": {"name": "file_output", "config": {"path": str(path.resolve())}},
                     "format": {"name": "json", "config": {"update_format": "insert_delete", "array": False}}}
        for i, (name, path) in enumerate(paths.items())
    }
    config = directory / "config.json"
    settings = {"workers": 1, "dev_tweaks": {"now_offset": clock, "now_http_driven": True}, "outputs": outputs}
    if configure is None:
        config.write_text(json.dumps(settings))
    else:
        configure(config, settings)
    transcript = []
    with ExitStack() as stack:
        log = stack.enter_context((directory / "server.log").open("xb"))
        proc = subprocess.Popen([executable.resolve(), "--bind-address", "127.0.0.1",
                                 "--config-file", config.resolve(), "--initial", "running",
                                 "--deployment-id", str(uuid.uuid4()), *engine_args],
                                cwd=directory, stdout=log, stderr=log)
        try:
            def wait_for(test):
                deadline = time.monotonic() + timeout
                while proc.poll() is None:
                    result = test()
                    if result:
                        return result
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Pipeline replay timed out. See {log.name}")
                    time.sleep(0.05)
                raise RuntimeError(f"Pipeline exited with {proc.returncode}. See {log.name}")

            port = directory / "port"
            wait_for(port.is_file)
            base = f"http://127.0.0.1:{int(port.read_text())}"

            def request(path, data=None):
                req = Request(base + path, data=data, headers={"Content-Type": "application/json"})
                with urlopen(req, timeout=timeout) as response:
                    return json.load(response)

            def ready():
                try:
                    return request("/status")["runtime_status"] == "Running"
                except HTTPError as error:
                    if error.code != 503:
                        raise
                    return False

            wait_for(ready)
            files = {name: stack.enter_context(path.open()) for name, path in paths.items()}
            for index, step in enumerate(steps):
                table = quote(input_names.get(step["table"], step["table"]), safe="")
                body = record_json(step["changes"]).encode()
                token = request(f"/ingress/{table}?format=json&array=true&update_format=insert_delete", body)["token"]
                status = "/completion_status?" + urlencode({"token": token})
                wait_for(lambda: request(status)["status"] == "complete")
                rows = {name: checked_rows([read_records(line) for line in stream], None)
                        for name, stream in files.items()}
                transcript.append(rows)
                (directory / "transcript.json").write_text(record_json(transcript) + "\n")
                check_step(index, step, rows, names)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    return transcript
