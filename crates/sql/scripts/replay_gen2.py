"""Run an emitted Gen-2 circuit with the Forge server and its compiled UDFs."""

import json
import shutil

from replay_pipeline import replay
from run_determinism import file_digest


def replay_gen2(server, artifacts, fixture, output, *, timeout, udf_library=None, udf_source_checksum=None):
    schema = json.loads((artifacts / "schema.json").read_bytes())
    if bool(udf_source_checksum) != bool(udf_library):
        raise ValueError("Forge UDF replay requires the library and its source checksum together")
    ir = {"mir": {}, "program_schema": schema}
    args = []
    if udf_library:
        ir["udf_library"] = {"source_checksum": udf_source_checksum, "integrity_checksum": file_digest(udf_library)}
        args = ["--udf-library", udf_library.resolve()]

    def configure(path, settings):
        # Embed the emitted circuit verbatim. A large program can exceed the
        # memory available for a second, Python-owned copy of its JSON tree.
        with path.open("xb") as config, (artifacts / "circuit.json").open("rb") as circuit:
            def append_members(fields):
                for key, value in fields.items():
                    config.write(b"," + json.dumps(key).encode() + b":" + json.dumps(value).encode())

            config.write(b'{"program_ir":{"circuit_ir":')
            shutil.copyfileobj(circuit, config, length=1024 * 1024)
            append_members(ir)
            config.write(b"}")
            append_members(settings)
            config.write(b"}")

    return replay(server, fixture, output, timeout=timeout, schema=schema, configure=configure, engine_args=args)
