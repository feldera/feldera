"""Exercise a linked pipeline through its HTTP input and file output connectors."""

from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
import uuid


def replay(executable, fixture, directory, timeout=120):
    directory.mkdir()
    steps = json.loads(fixture.read_bytes())
    if not steps or not any(rows for step in steps for rows in step["expected"].values()):
        raise ValueError("A replay must exercise at least one observable output change")
    names = sorted({name for step in steps for name in step["expected"]})
    paths = {name: directory / f"output-{i}.jsonl" for i, name in enumerate(names)}
    outputs = {
        f"out-{i}": {"stream": name, "transport": {"name": "file_output", "config": {"path": str(path.resolve())}},
                     "format": {"name": "json", "config": {"update_format": "insert_delete", "array": False}}}
        for i, (name, path) in enumerate(paths.items())
    }
    config = directory / "config.json"
    config.write_text(json.dumps({"workers": 1, "clock_resolution_usecs": None, "outputs": outputs}))
    transcript = []
    with ExitStack() as stack:
        log = stack.enter_context((directory / "server.log").open("xb"))
        proc = subprocess.Popen([executable.resolve(), "--config-file", config.resolve(), "--initial", "running",
                                 "--deployment-id", str(uuid.uuid4())], cwd=directory, stdout=log, stderr=log)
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
                table = quote(step["table"], safe="")
                body = json.dumps(step["changes"]).encode()
                token = request(f"/ingress/{table}?format=json&array=true&update_format=insert_delete", body)["token"]
                status = "/completion_status?" + urlencode({"token": token})
                wait_for(lambda: request(status)["status"] == "complete")
                rows = {name: sorted((json.loads(line) for line in stream),
                                     key=lambda row: json.dumps(row, sort_keys=True)) for name, stream in files.items()}
                expected = {name: sorted(step["expected"].get(name, []), key=lambda row: json.dumps(row, sort_keys=True))
                            for name in names}
                transcript.append(rows)
                if rows != expected:
                    raise ValueError(f"Replay step {index} produced {rows}, expected {expected}")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    (directory / "transcript.json").write_text(json.dumps(transcript, indent=2) + "\n")
    return transcript
