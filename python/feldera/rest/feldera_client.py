import json
import logging
import pathlib
import time
import warnings
from decimal import Decimal
from typing import Any, Dict, Generator, List, Mapping, Optional
from urllib.parse import quote

import pyarrow as pa
import pyarrow.ipc
import requests

from feldera._long_operation_warning import LongOperationWarning
from feldera.enums import BootstrapPolicy, PipelineFieldSelector, PipelineStatus
from feldera.rest._helpers import determine_client_version
from feldera.rest._httprequests import HttpRequests
from feldera.rest.config import ApiKey, Config  # noqa: F401 — re-exported
from feldera.rest.errors import (
    TableReloadNotAllowedError,
    FelderaAPIError,
    FelderaError,
    FelderaTimeoutError,
)
from feldera.rest.feldera_config import FelderaConfig
from feldera.rest.logs import LogPosition, LogStream
from feldera.rest.pipeline import Pipeline
from feldera.tags import _normalize_tags
from feldera.rest.retry import RetryConfig

logger = logging.getLogger(__name__)


def _validate_reloadable_tables(
    pipeline_name: str,
    runtime_status_details: Optional[Mapping[str, Any]],
    reloadable_tables: List[str],
) -> None:
    """Raise `TableReloadNotAllowedError` unless every table that the bootstrap
    awaiting approval modifies is in `reloadable_tables`.

    Bootstrapping truncates a modified table and resets its input connectors,
    so the table is reloaded from its connectors.

    Names must match the diff exactly
    """

    approval_diff = (runtime_status_details or {}).get("approval_diff")
    if not approval_diff:
        raise TableReloadNotAllowedError(
            pipeline_name,
            "the pipeline did not report the changes awaiting approval",
            approval_diff,
        )

    program_diff = approval_diff["program_diff"]
    if program_diff is None:
        raise TableReloadNotAllowedError(
            pipeline_name,
            "the pipeline could not compute the program diff: "
            f"{approval_diff['program_diff_error']}",
            approval_diff,
        )

    allowed = set(reloadable_tables)
    blocked = [
        table for table in program_diff["modified_tables"] if table not in allowed
    ]
    if blocked:
        raise TableReloadNotAllowedError(
            pipeline_name,
            f"modified tables not in reloadable_tables: {', '.join(blocked)}",
            approval_diff,
            blocked,
        )


def _validate_no_none_keys_in_map(data):
    def validate_no_none_keys(d: Dict[Any, Any]) -> None:
        for k, v in d.items():
            if isinstance(v, dict) and any(k is None for k in v.keys()):
                raise ValueError("keys of SQL MAP objects cannot be NULL")

    if isinstance(data, list):
        for datum in data:
            validate_no_none_keys(datum)
    elif isinstance(data, dict):
        validate_no_none_keys(data)
    else:
        return


def _open_api_transaction(global_metrics: Mapping[str, Any]) -> Optional[int]:
    """Return the ID of the transaction that the API started and did not yet
    commit, or `None` if there is no such transaction.

    `transaction_id` in `global_metrics` is the transaction that the pipeline
    runs now.  That can be an earlier transaction that is still committing, so
    this uses the initiators of the transaction instead.
    """

    initiators = global_metrics.get("transaction_initiators")
    if initiators is None:
        # A pipeline that does not report initiators.
        return global_metrics["transaction_id"] or None
    if initiators.get("initiated_by_api") != "Started":
        return None
    return initiators.get("transaction_id")


def _transaction_pending(
    global_metrics: Mapping[str, Any], transaction_id: int
) -> bool:
    """Return true if transaction `transaction_id` did not yet commit.

    The transaction can be the one that the pipeline runs now, or the next one,
    which waits for an earlier transaction to commit.
    """

    initiators = global_metrics.get("transaction_initiators") or {}
    return transaction_id in (
        global_metrics["transaction_id"],
        initiators.get("transaction_id"),
    )


def _prepare_boolean_input(value: bool) -> str:
    return "true" if value else "false"


class FelderaClient:
    """
    A client for the Feldera HTTP API.

    The client is initialized with the configuration needed for interacting with the
    Feldera HTTP API, which it uses in its calls. Its methods are implemented
    by issuing one or more HTTP requests to the API, and as such can provide higher
    level operations (e.g., support waiting for the success of asynchronous HTTP API
    functionality).
    """

    def __init__(
        self,
        url: Optional[str] = None,
        api_key: Optional[ApiKey] = None,
        timeout: Optional[float] = None,
        connection_timeout: Optional[float] = None,
        requests_verify: Optional[bool | str] = None,
        retry_config: Optional[RetryConfig] = None,
        tenant: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
    ) -> None:
        """
        Constructs a Feldera client.

        :param url: (Optional) URL to the Feldera API.
            The default is read from the `FELDERA_HOST` environment variable;
            if the variable is not set, the default is `"http://localhost:8080"`.
        :param api_key: (Optional) Bearer credential. Either:
            - a string — a Feldera API key (`"apikey:..."`) or a long-lived JWT;
            - a zero-arg callable returning a string — resolved before every
              request, suitable for short-lived OIDC tokens (Kubernetes
              projected SA token, GitHub Actions OIDC, Tailscale tsidp, ...).
              On HTTP 401 the callable is re-invoked once and the request
              retried, so a token expiring mid-flight in a long-running
              script self-heals.

            The default is read from the `FELDERA_API_KEY` environment variable;
            if the variable is not set, the default is `None` (no API key is provided).
        :param timeout: (Optional) Duration in seconds that the client will wait to receive
            a response of an HTTP request, after which it times out.
            The default is `None` (wait indefinitely; no timeout is enforced).
        :param connection_timeout: (Optional) Duration in seconds that the client will wait
            to establish the connection of an HTTP request, after which it times out.
            The default is `None` (wait indefinitely; no timeout is enforced).
        :param requests_verify: (Optional) The `verify` parameter passed to the `requests` library,
            which is used internally to perform HTTP requests.
            See also: https://requests.readthedocs.io/en/latest/user/advanced/#ssl-cert-verification .
            The default is based on the `FELDERA_HTTPS_TLS_CERT` or the `FELDERA_TLS_INSECURE` environment variable.
            By setting `FELDERA_HTTPS_TLS_CERT` to a path, the default becomes the CA bundle it points to.
            By setting `FELDERA_TLS_INSECURE` to `"1"`, `"true"` or `"yes"` (all case-insensitive), the default becomes
            `False` which means to disable TLS verification by default. If both variables are set, the former takes
            priority over the latter. If neither variable is set, the default is `True`.
        :param retry_config: (Optional) Retry behavior for transient HTTP failures
            (408, 502, 503, 504, timeouts). The default is `RetryConfig()` — 3 retries
            with exponential backoff starting at 2 seconds.
        :param tenant: (Optional) Tenant to act in, sent as the `Feldera-Tenant`
            header. A platform owner uses this to select any tenant (by name or
            UUID); a regular user, to disambiguate among the tenants their token
            authorizes. The default is read from `FELDERA_TENANT`; if unset, the
            server uses the token's own tenant.
        :param headers: (Optional) Extra HTTP headers sent with every request,
            as a mapping of name to value. A header given here replaces the one
            the client would otherwise send under that name, whatever case
            either spells it in. `Content-Type` is the exception: each request
            sets its own, because it describes the body the client serialized.

            Use it to reach a deployment behind an authenticating proxy, which
            admits a request by its own session cookie rather than by a Feldera
            API key::

                FelderaClient(url, headers={"Cookie": alb_session_cookie})

            The default is no extra headers.
        """

        self.config = Config(
            url=url,
            api_key=api_key,
            timeout=timeout,
            connection_timeout=connection_timeout,
            requests_verify=requests_verify,
            retry_config=retry_config,
            tenant=tenant,
            headers=headers,
        )
        self.http = HttpRequests(self.config)

        try:
            client_version = determine_client_version()
            server_config = self.get_config()
            if client_version != server_config.version:
                logger.warning(
                    f"Feldera client is on version {client_version} while server is at "
                    f"{server_config.version}. There could be incompatibilities."
                )
        except Exception as e:
            logger.error(f"Failed to connect to Feldera API: {e}")
            raise e

    @staticmethod
    def localhost(port: int = 8080) -> "FelderaClient":
        """
        Create a FelderaClient that connects to the local Feldera instance
        """

        return FelderaClient(f"http://127.0.0.1:{port}")

    def get_pipeline(
        self, pipeline_name: str, field_selector: PipelineFieldSelector
    ) -> Pipeline:
        """
        Get a pipeline by name

        :param pipeline_name: The name of the pipeline
        :param field_selector: Choose what pipeline information to refresh; see PipelineFieldSelector enum definition.
        """

        resp = self.http.get(
            f"/pipelines/{pipeline_name}?selector={field_selector.value}"
        )

        return Pipeline.from_dict(resp)

    def get_runtime_config(self, pipeline_name) -> Mapping[str, Any]:
        """
        Get the runtime config of a pipeline by name

        :param pipeline_name: The name of the pipeline
        """

        resp: Mapping[str, Any] = self.http.get(f"/pipelines/{pipeline_name}")

        runtime_config: Mapping[str, Any] | None = resp.get("runtime_config")
        if runtime_config is None:
            raise ValueError(f"Pipeline {pipeline_name} has no runtime config")

        return runtime_config

    def pipelines(
        self, selector: PipelineFieldSelector = PipelineFieldSelector.STATUS
    ) -> list[Pipeline]:
        """
        Get all pipelines
        """

        resp = self.http.get(
            path=f"/pipelines?selector={selector.value}",
        )

        return [Pipeline.from_dict(pipeline) for pipeline in resp]

    def _wait_for_compilation(
        self,
        name: str,
        expected_program_version: int | None = None,
        timeout_s: float | None = None,
        poll_interval_s: float = 1.0,
    ) -> Pipeline:
        """Wait for pipeline compilation -- internal use only."""
        wait = ["Pending", "CompilingSql", "SqlCompiled", "CompilingRust"]
        start_time = time.monotonic()
        wait_for_compilation = LongOperationWarning(
            logger,
            lambda elapsed: f"still compiling {name}, waited {elapsed:.1f} seconds",
            lambda elapsed: f"{name} finished compiling after {elapsed:.1f} seconds",
        )
        while True:
            elapsed = time.monotonic() - start_time
            if timeout_s is not None and elapsed > timeout_s:
                raise TimeoutError(
                    f"Timed out waiting for pipeline '{name}' to compile "
                    f"(expected program_version >= {expected_program_version})"
                )

            p = self.get_pipeline(name, PipelineFieldSelector.STATUS)
            status = p.program_status

            if status == "Success":
                wait_for_compilation.done()
                if expected_program_version is None:
                    return self.get_pipeline(name, PipelineFieldSelector.ALL)

                # Accept a newer version: the compiler also bumps the version
                # when it adopts a pipeline whose platform version differs
                # from its own (e.g. during a rolling upgrade).
                current_version = p.program_version or 0
                if current_version > expected_program_version:
                    # Also the result of a concurrent edit by another client.
                    logger.warning(
                        "pipeline '%s' compiled program version %d, newer than "
                        "the expected version %d",
                        name,
                        current_version,
                        expected_program_version,
                    )
                if current_version >= expected_program_version:
                    return self.get_pipeline(name, PipelineFieldSelector.ALL)
                else:
                    raise RuntimeError(
                        f"program version ({current_version}) < expected program version ({expected_program_version})"
                    )
            elif status not in wait:
                p = self.get_pipeline(name, PipelineFieldSelector.ALL)

                # error handling for SQL compilation errors
                if status == "SqlError":
                    sql_errors = p.program_error["sql_compilation"]["messages"]
                    if sql_errors:
                        err_msg = f"Pipeline {name} failed to compile:\n"
                        for sql_error in sql_errors:
                            err_msg += (
                                f"{sql_error['error_type']}\n{sql_error['message']}\n"
                            )
                            err_msg += f"Code snippet:\n{sql_error['snippet']}"
                        raise RuntimeError(err_msg)

                error_message = f"The program failed to compile: {status}\n"

                rust_error = p.program_error.get("rust_compilation")
                if rust_error is not None:
                    error_message += f"Rust Error: {rust_error}\n"

                system_error = p.program_error.get("system_error")
                if system_error is not None:
                    error_message += f"System Error: {system_error}"

                raise RuntimeError(error_message)

            wait_for_compilation.check()
            time.sleep(poll_interval_s)

    def __wait_for_pipeline_state(
        self,
        pipeline_name: str,
        state: str,
        timeout_s: Optional[float] = None,
        start: bool = True,
        poll_interval_s: float = 0.5,
    ):
        start_time = time.monotonic()
        wait_for_state = LongOperationWarning(
            logger,
            lambda elapsed: (
                f"still waiting for {pipeline_name} to transition to "
                f"'{state}', waited {elapsed:.1f} seconds"
            ),
            lambda elapsed: (
                f"{pipeline_name} transitioned to '{state}' after {elapsed:.1f} seconds"
            ),
        )

        while True:
            if timeout_s is not None:
                elapsed = time.monotonic() - start_time
                if elapsed > timeout_s:
                    raise TimeoutError(
                        f"Timed out waiting for pipeline {pipeline_name} to "
                        f"transition to '{state}' state"
                    )

            resp = self.get_pipeline(pipeline_name, PipelineFieldSelector.STATUS)
            status = resp.deployment_status

            if status.lower() == state.lower():
                wait_for_state.done()
                break
            elif (
                status == "Stopped"
                and len(resp.deployment_error or {}) > 0
                and resp.deployment_desired_status == "Stopped"
            ):
                err_msg = "Unable to START the pipeline:\n" if start else ""
                raise RuntimeError(
                    f"""{err_msg}Unable to transition the pipeline to '{state}'.
Reason: The pipeline is in a STOPPED state due to the following error:
{resp.deployment_error.get("message", "")}"""
                )

            wait_for_state.check()
            time.sleep(poll_interval_s)

    def __wait_for_pipeline_state_one_of(
        self,
        pipeline_name: str,
        states: list[str],
        timeout_s: float | None = None,
        start: bool = True,
        poll_interval_s: float = 0.5,
    ) -> PipelineStatus:
        start_time = time.monotonic()
        states = [state.lower() for state in states]
        wait_for_states = LongOperationWarning(
            logger,
            lambda elapsed: (
                f"still waiting for {pipeline_name} to transition to "
                f"one of {states}, waited {elapsed:.1f} seconds"
            ),
            lambda elapsed: f"{pipeline_name} transitioned after {elapsed:.1f} seconds",
        )

        while True:
            if timeout_s is not None:
                elapsed = time.monotonic() - start_time
                if elapsed > timeout_s:
                    raise TimeoutError(
                        f"Timed out waiting for pipeline {pipeline_name} to"
                        f"transition to one of the states: {states}"
                    )

            resp = self.get_pipeline(pipeline_name, PipelineFieldSelector.STATUS)
            status = resp.deployment_status

            if status.lower() in states:
                wait_for_states.done()
                return PipelineStatus.from_str(status)
            elif (
                status == "Stopped"
                and len(resp.deployment_error or {}) > 0
                and resp.deployment_desired_status == "Stopped"
            ):
                err_msg = "Unable to START the pipeline:\n" if start else ""
                raise RuntimeError(
                    f"""{err_msg}Unable to transition the pipeline to one of the states: {states}.
Reason: The pipeline is in a STOPPED state due to the following error:
{resp.deployment_error.get("message", "")}"""
                )
            wait_for_states.check()
            time.sleep(poll_interval_s)

    def create_pipeline(self, pipeline: Pipeline, wait: bool = True) -> Pipeline:
        """
        Create a pipeline if it doesn't exist and wait for it to compile

        :param pipeline: The pipeline to create
        :param wait: Whether to wait for the pipeline to compile. True by default
        """

        body = {
            "name": pipeline.name,
            "program_code": pipeline.program_code,
            "udf_rust": pipeline.udf_rust,
            "udf_toml": pipeline.udf_toml,
            "program_config": pipeline.program_config,
            "runtime_config": pipeline.runtime_config,
            "description": pipeline.description or "",
            "tags": _normalize_tags(pipeline.tags),
        }

        self.http.post(
            path="/pipelines",
            body=body,
        )

        if not wait:
            return pipeline

        return self._wait_for_compilation(pipeline.name)

    def create_or_update_pipeline(
        self, pipeline: Pipeline, wait: bool = True
    ) -> Pipeline:
        """
        Create a pipeline if it doesn't exist or update a pipeline and wait for
        it to compile

        :param pipeline: The pipeline to create or update
        :param wait: Whether to wait for the pipeline to compile. True by default
        :return: The created or updated pipeline
        """

        body = {
            "name": pipeline.name,
            "program_code": pipeline.program_code,
            "udf_rust": pipeline.udf_rust,
            "udf_toml": pipeline.udf_toml,
            "program_config": pipeline.program_config,
            "runtime_config": pipeline.runtime_config,
            "description": pipeline.description or "",
            "tags": _normalize_tags(pipeline.tags),
        }

        # Upsert by name: applying the same body twice yields the same
        # pipeline, so a dropped connection is safe to retry.
        self.http.put(
            path=f"/pipelines/{pipeline.name}",
            body=body,
            idempotent=True,
        )

        if not wait:
            return pipeline

        return self._wait_for_compilation(pipeline.name)

    def patch_pipeline(
        self,
        name: str,
        sql: Optional[str] = None,
        udf_rust: Optional[str] = None,
        udf_toml: Optional[str] = None,
        program_config: Optional[Mapping[str, Any]] = None,
        runtime_config: Optional[Mapping[str, Any]] = None,
        description: Optional[str] = None,
        tags: Optional[List[str]] = None,
    ):
        """
        Incrementally update pipeline

        :param name: The name of the pipeline

        Each field is patched independently: a provided value overwrites the
        stored one, and a field left as ``None`` is omitted from the request and
        leaves the stored value untouched. To clear the description or tags, pass
        an empty string or empty list, respectively.

        Tags, when provided, are normalized before being sent: color variants of
        the same display name are collapsed and the result is stored in API server database
        in lexicographic order (see :mod:`feldera.tags`).
        """

        self.http.patch(
            path=f"/pipelines/{name}",
            body={
                "program_code": sql,
                "udf_rust": udf_rust,
                "udf_toml": udf_toml,
                "program_config": program_config,
                "runtime_config": runtime_config,
                "description": description,
                "tags": _normalize_tags(tags) if tags is not None else None,
            },
        )

    def testing_force_update_platform_version(self, name: str, platform_version: str):
        self.http.post(
            path=f"/pipelines/{name}/testing",
            params={"set_platform_version": platform_version},
        )

    def update_pipeline_runtime(self, name: str):
        """
        Recompile a pipeline with the Feldera runtime version included in the currently installed Feldera platform.

        :param name: The name of the pipeline
        """

        self.http.post(path=f"/pipelines/{name}/update_runtime")

    def delete_pipeline(self, name: str):
        """
        Deletes a pipeline by name

        :param name: The name of the pipeline
        """
        self.http.delete(
            path=f"/pipelines/{name}",
            idempotent=True,
        )

    def stage_program(
        self,
        name: str,
        sql: Optional[str] = None,
        udf_rust: Optional[str] = None,
        udf_toml: Optional[str] = None,
        program_config: Optional[Mapping[str, Any]] = None,
    ) -> Optional[dict]:
        """
        Stage a program that replaces the active program at the next start.
        The staged program compiles while the pipeline continues to run the
        active program. Requires the unstable feature ``staged_program``.

        A field left as ``None`` keeps its staged value, or its active value
        if no program is staged.

        :param name: The name of the pipeline
        :return: The staged program, or ``None`` if the program is the same as
            the active program. Then the pipeline has no staged program.
        """

        resp = self.http.patch(
            path=f"/pipelines/{name}/staged",
            body={
                "program_code": sql,
                "udf_rust": udf_rust,
                "udf_toml": udf_toml,
                "program_config": program_config,
            },
        )
        return resp.get("staged_program")

    def discard_staged_program(self, name: str):
        """
        Delete the staged program of a pipeline. The active program does not
        change.

        :param name: The name of the pipeline
        :raises FelderaAPIError: If the pipeline has no staged program.
        """

        self.http.delete(path=f"/pipelines/{name}/staged")

    def wait_for_staged_program(
        self,
        name: str,
        timeout_s: Optional[float] = None,
        poll_interval_s: float = 1.0,
        expected: Optional[Mapping[str, Any]] = None,
    ) -> dict:
        """
        Wait until the staged program of a pipeline compiles.

        :param name: The name of the pipeline
        :param timeout_s: The maximum time in seconds to wait. ``None`` waits
            without a limit.
        :param poll_interval_s: The time in seconds between two status checks.
        :param expected: The staged program to wait for, as
            :meth:`stage_program` returns it. If set, the wait fails when a
            different program replaces it.
        :return: The staged program, with status ``Success``.
        :raises RuntimeError: If the pipeline has no staged program, the
            staged program fails to compile, or a different program replaces
            ``expected``.
        :raises TimeoutError: If the staged program does not compile in time.
        """

        compiling = ["Pending", "CompilingSql", "SqlCompiled", "CompilingRust"]
        start_time = time.monotonic()
        while True:
            p = self.get_pipeline(name, PipelineFieldSelector.STATUS)
            staged = getattr(p, "staged_program", None)
            if staged is None:
                raise RuntimeError(f"Pipeline {name} has no staged program")
            if (
                expected is not None
                and staged["program_version"] != expected["program_version"]
            ):
                # The manager stages the same program again at a new platform
                # version. Only a different program is an error.
                full = getattr(
                    self.get_pipeline(name, PipelineFieldSelector.ALL),
                    "staged_program",
                    None,
                )
                fields = ["program_code", "udf_rust", "udf_toml", "program_config"]
                if full is None or any(full.get(f) != expected.get(f) for f in fields):
                    raise RuntimeError(
                        f"A different program replaced version "
                        f"{expected['program_version']} of the staged program of "
                        f"pipeline {name} during the wait"
                    )
                expected = full
                continue
            status = staged["program_status"]
            if status == "Success":
                return staged
            if status not in compiling:
                # Only the `all` selector returns the compilation errors.
                full = getattr(
                    self.get_pipeline(name, PipelineFieldSelector.ALL),
                    "staged_program",
                    None,
                )
                raise RuntimeError(
                    f"The staged program of pipeline {name} failed to compile: "
                    f"{status}\n{(full or staged).get('program_error')}"
                )
            if timeout_s is not None and time.monotonic() - start_time > timeout_s:
                raise TimeoutError(
                    f"Timed out waiting for the staged program of pipeline "
                    f"{name} to compile"
                )
            time.sleep(poll_interval_s)

    def get_pipeline_deployment(self, name: str) -> dict:
        """
        Get the desired and current CPU, memory, and storage of each host of the pipeline

        :param name: The name of the pipeline
        """

        return self.http.get(
            path=f"/pipelines/{name}/deployment",
        )

    def get_pipeline_stats(self, name: str) -> dict:
        """
        Get the pipeline metrics and performance counters

        :param name: The name of the pipeline
        """

        resp = self.http.get(
            path=f"/pipelines/{name}/stats",
        )

        return resp

    def get_pipeline_metrics(self, name: str, format: str = "prometheus"):
        """
        Get the pipeline circuit metrics

        :param name: The name of the pipeline
        :param format: The metrics format, "prometheus" (default) or "json".
        :return: Prometheus exposition text as `str`, or a `dict` for "json".
        """

        return self.http.get(
            path=f"/pipelines/{name}/metrics",
            params={"format": format},
        )

    def get_pipeline_logs(
        self, pipeline_name: str, follow: bool = True
    ) -> Generator[str, None, None]:
        """
        Get the pipeline logs

        :param name: The name of the pipeline
        :param follow: Set False to stop after the retained logs instead of
            waiting for new lines. A server older than this parameter ignores it.
        :return: A generator yielding the logs, one line at a time.
        """
        chunk: bytes
        with self.http.get(
            path=f"/pipelines/{pipeline_name}/logs",
            # The server parses only lowercase `false`, not Python's `False`.
            params=None if follow else {"follow": "false"},
            stream=True,
        ) as resp:
            for chunk in resp.iter_lines(chunk_size=50000000):
                if chunk:
                    yield chunk.decode("utf-8")

    def resume_pipeline_logs(
        self, pipeline_name: str, cursor: Optional[str] = None
    ) -> LogStream:
        """
        Open the pipeline logs stream, starting from the last read line (cursor).

        Where :meth:`get_pipeline_logs` replays the whole retained buffer on every
        connection, this delivers only the lines following `cursor`.

        The logs buffer is discarded when the runner restarts or the pipeline is deleted,
        and survives a pipeline being stopped and started. A cursor issued during an
        earlier lifetime of the buffer is not an error: the stream starts at the beginning
        of the retained buffer, and `LogPosition.gap` names the lines that were lost. A
        reader is therefore never locked out of its logs by a stale cursor.

        :param pipeline_name: The name of the pipeline.
        :param cursor: The position to resume after, as returned by
            :meth:`feldera.rest.logs.LogStream.cursor`. `None` starts at the beginning of
            the retained buffer.
        :return: The open stream. Close it when done reading.
        """
        resp = self.http.get(
            path=f"/pipelines/{pipeline_name}/logs",
            params={"cursor": cursor if cursor is not None else ""},
            stream=True,
        )
        return LogStream(resp, LogPosition.from_headers(resp.headers))

    def activate_pipeline(
        self, pipeline_name: str, wait: bool = True, timeout_s: Optional[float] = None
    ) -> Optional[PipelineStatus]:
        """

        :param pipeline_name: The name of the pipeline to activate
        :param wait: Set True to wait for the pipeline to activate. True by
            default
        :param timeout_s: The amount of time in seconds to wait for the
            pipeline to activate.
        """

        # Desired-state setter: activating an already-activating pipeline is
        # a no-op, so a dropped connection is safe to retry.
        self.http.post(
            path=f"/pipelines/{pipeline_name}/activate",
            idempotent=True,
        )

        if not wait:
            return None

        return self.__wait_for_pipeline_state_one_of(
            pipeline_name, ["running", "AwaitingApproval"], timeout_s
        )

    def _inner_start_pipeline(
        self,
        pipeline_name: str,
        initial: str = "running",
        bootstrap_policy: Optional[BootstrapPolicy] = None,
        silent_bootstrap: bool = False,
        concurrent_bootstrap: bool = False,
        wait: bool = True,
        timeout_s: Optional[float] = None,
        dismiss_error: bool = True,
        reloadable_tables: Optional[List[str]] = None,
        staged_program_version: Optional[int] = None,
    ) -> Optional[PipelineStatus]:
        """

        :param pipeline_name: The name of the pipeline to start
        :param initial: The initial state to start the pipeline in. "running"
            by default.
        :param wait: Set True to wait for the pipeline to start. True by default
        :param timeout_s: The amount of time in seconds to wait for the
            pipeline to start.
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload, with
            `bootstrap_policy=BootstrapPolicy.ALLOW`. See `Pipeline.start`.
        """
        if reloadable_tables is not None:
            if bootstrap_policy != BootstrapPolicy.ALLOW:
                raise ValueError(
                    "reloadable_tables requires bootstrap_policy=BootstrapPolicy.ALLOW"
                )
            if not wait:
                raise ValueError("reloadable_tables requires wait=True")
            # With ALLOW the pipeline bootstraps before the SDK sees the diff.
            # Make it wait, and approve below if the diff permits.
            bootstrap_policy = BootstrapPolicy.AWAIT_APPROVAL

        start_params = {}

        # Any error is dismissed separately in order to make sure we only dismiss any error
        # BEFORE it was started, not after it has been started by this call
        if dismiss_error:
            self.http.post(
                path=f"/pipelines/{pipeline_name}/dismiss_error", idempotent=True
            )
        start_params["dismiss_error"] = "false"

        start_params["initial"] = initial
        if bootstrap_policy is not None:
            start_params["bootstrap_policy"] = bootstrap_policy.value

        if silent_bootstrap:
            start_params["silent_bootstrap"] = "true"

        if concurrent_bootstrap:
            start_params["concurrent_bootstrap"] = "true"

        if staged_program_version is not None:
            start_params["staged_program_version"] = str(staged_program_version)

        # Desired-state setters (start/pause/stop): repeating the request
        # yields the same desired state, so a dropped connection is safe to
        # retry.
        self.http.post(
            path=f"/pipelines/{pipeline_name}/start",
            params=start_params,
            idempotent=True,
        )

        if not wait:
            return None

        deadline = None if timeout_s is None else time.monotonic() + timeout_s
        status = self.__wait_for_pipeline_state_one_of(
            pipeline_name,
            [initial, "AwaitingApproval"],
            timeout_s,
        )
        if reloadable_tables is None or status != PipelineStatus.AWAITINGAPPROVAL:
            return status

        details = self.get_pipeline(
            pipeline_name, PipelineFieldSelector.STATUS
        ).deployment_runtime_status_details
        _validate_reloadable_tables(pipeline_name, details, reloadable_tables)

        self.approve_pipeline(
            pipeline_name,
            silent_bootstrap=silent_bootstrap,
            concurrent_bootstrap=concurrent_bootstrap,
        )
        return self.__wait_for_pipeline_state_one_of(
            pipeline_name,
            [initial],
            None if deadline is None else max(0.0, deadline - time.monotonic()),
        )

    def start_pipeline(
        self,
        pipeline_name: str,
        bootstrap_policy: Optional[BootstrapPolicy] = None,
        silent_bootstrap: bool = False,
        concurrent_bootstrap: bool = False,
        wait: bool = True,
        timeout_s: Optional[float] = None,
        dismiss_error: bool = True,
        reloadable_tables: Optional[List[str]] = None,
        staged_program_version: Optional[int] = None,
    ) -> Optional[PipelineStatus]:
        """

        :param pipeline_name: The name of the pipeline to start
        :param wait: Set True to wait for the pipeline to start.
            True by default
        :param timeout_s: The amount of time in seconds to wait for the
            pipeline to start.
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload, with
            `bootstrap_policy=BootstrapPolicy.ALLOW`. See `Pipeline.start`.
        :param staged_program_version: Start with the staged program of this
            version: see :meth:`stage_program`. The pipeline must be stopped.
        """

        return self._inner_start_pipeline(
            pipeline_name,
            "running",
            bootstrap_policy,
            silent_bootstrap,
            concurrent_bootstrap,
            wait,
            timeout_s,
            dismiss_error,
            reloadable_tables,
            staged_program_version,
        )

    def start_pipeline_as_paused(
        self,
        pipeline_name: str,
        bootstrap_policy: Optional[BootstrapPolicy] = None,
        silent_bootstrap: bool = False,
        concurrent_bootstrap: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
        dismiss_error: bool = True,
        reloadable_tables: Optional[List[str]] = None,
        staged_program_version: Optional[int] = None,
    ) -> Optional[PipelineStatus]:
        """
        :param pipeline_name: The name of the pipeline to start as paused.
        :param wait: Set True to wait for the pipeline to start as pause.
            True by default
        :param timeout_s: The amount of time in seconds to wait for the
            pipeline to start.
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload, with
            `bootstrap_policy=BootstrapPolicy.ALLOW`. See `Pipeline.start`.
        :param staged_program_version: Start with the staged program of this
            version: see :meth:`stage_program`. The pipeline must be stopped.
        """

        return self._inner_start_pipeline(
            pipeline_name,
            "paused",
            bootstrap_policy,
            silent_bootstrap,
            concurrent_bootstrap,
            wait,
            timeout_s,
            dismiss_error,
            reloadable_tables,
            staged_program_version,
        )

    def start_pipeline_as_standby(
        self,
        pipeline_name: str,
        bootstrap_policy: Optional[BootstrapPolicy] = None,
        silent_bootstrap: bool = False,
        concurrent_bootstrap: bool = False,
        wait: bool = True,
        timeout_s: Optional[float] = None,
        dismiss_error: bool = True,
        reloadable_tables: Optional[List[str]] = None,
        staged_program_version: Optional[int] = None,
    ):
        """
        :param pipeline_name: The name of the pipeline to start as standby.
        :param wait: Set True to wait for the pipeline to start as standby.
            True by default
        :param timeout_s: The amount of time in seconds to wait for the
            pipeline to start.
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload, with
            `bootstrap_policy=BootstrapPolicy.ALLOW`. See `Pipeline.start`.
        :param staged_program_version: Start with the staged program of this
            version: see :meth:`stage_program`. The pipeline must be stopped.
        """

        self._inner_start_pipeline(
            pipeline_name,
            "standby",
            bootstrap_policy,
            silent_bootstrap,
            concurrent_bootstrap,
            wait,
            timeout_s,
            dismiss_error,
            reloadable_tables,
            staged_program_version,
        )

    def resume_pipeline(
        self,
        pipeline_name: str,
        wait: bool = True,
        timeout_s: Optional[float] = None,
    ):
        """
        Resume a pipeline

        :param pipeline_name: The name of the pipeline to stop
        :param wait: Set True to wait for the pipeline to pause. True by default
        :param timeout_s: The amount of time in seconds to wait for the pipeline
            to pause.
        """

        self.http.post(
            path=f"/pipelines/{pipeline_name}/resume",
        )

        if not wait:
            return

        self.__wait_for_pipeline_state(pipeline_name, "running", timeout_s)

    def pause_pipeline(
        self,
        pipeline_name: str,
        wait: bool = True,
        timeout_s: Optional[float] = None,
    ):
        """
        Pause a pipeline

        :param pipeline_name: The name of the pipeline to stop
        :param error_message: The error message to show if the pipeline is in
             STOPPED state due to a failure.
        :param wait: Set True to wait for the pipeline to pause. True by default
        :param timeout_s: The amount of time in seconds to wait for the pipeline
            to pause.
        """

        self.http.post(
            path=f"/pipelines/{pipeline_name}/pause",
            idempotent=True,
        )

        if not wait:
            return

        self.__wait_for_pipeline_state(pipeline_name, "paused", timeout_s)

    def approve_pipeline(
        self,
        pipeline_name: str,
        silent_bootstrap: bool = False,
        concurrent_bootstrap: bool = False,
    ):
        """
        Approve a pipeline awaiting approval to proceed with bootstrapping.

        :param pipeline_name: The name of the pipeline to approve.
        :param silent_bootstrap: Set True to bootstrap with output connectors
            disabled, so no records are emitted during the bootstrap phase.
            False by default.
        :param concurrent_bootstrap: Set True to bootstrap new and modified views
            concurrently, keeping the pre-existing views live while the new ones
            backfill in the background. Mutually exclusive with
            `silent_bootstrap`. False by default.
        """

        params = {}
        if silent_bootstrap:
            params["silent_bootstrap"] = "true"
        if concurrent_bootstrap:
            params["concurrent_bootstrap"] = "true"

        self.http.post(
            path=f"/pipelines/{pipeline_name}/approve",
            params=params,
        )

    def stop_pipeline(
        self,
        pipeline_name: str,
        force: bool,
        wait: bool = True,
        timeout_s: Optional[float] = None,
    ):
        """
        Stop a pipeline

        :param pipeline_name: The name of the pipeline to stop
        :param force: Set True to immediately scale compute resources to zero.
            Set False to automatically checkpoint before stopping.
        :param wait: Set True to wait for the pipeline to stop. True by default
        :param timeout_s: The amount of time in seconds to wait for the pipeline
            to stop.
        """

        params = {"force": str(force).lower()}

        self.http.post(
            path=f"/pipelines/{pipeline_name}/stop",
            params=params,
            idempotent=True,
        )

        if not wait:
            return

        start = time.monotonic()
        wait_for_stop = LongOperationWarning(
            logger,
            lambda elapsed: (
                f"still stopping {pipeline_name}, waited {elapsed:.1f} seconds"
            ),
            lambda elapsed: f"{pipeline_name} stopped after {elapsed:.1f} seconds",
        )

        while True:
            if timeout_s is not None and time.monotonic() - start > timeout_s:
                raise FelderaTimeoutError(
                    f"timeout error: pipeline '{pipeline_name}' did not stop in {timeout_s} seconds"
                )

            status = self.get_pipeline(
                pipeline_name, PipelineFieldSelector.STATUS
            ).deployment_status

            if status == "Stopped":
                wait_for_stop.done()
                return

            wait_for_stop.check()
            time.sleep(0.1)

    def dismiss_error_pipeline(
        self,
        pipeline_name: str,
    ):
        """
        Dismisses the deployment error of a pipeline.

        :param pipeline_name: The name of the pipeline for which to dismiss the deployment error
        """
        self.http.post(path=f"/pipelines/{pipeline_name}/dismiss_error")

    def clear_storage(
        self,
        pipeline_name: str,
        wait: bool = True,
        timeout_s: float | None = None,
        poll_interval_s: float = 0.25,
    ):
        """
        Clears the storage of the pipeline.
        Once started, this action cannot be canceled, and will delete all the pipeline storage.

        :param pipeline_name: Name of the pipeline.
        :param wait: Set `True` to wait for the pipeline storage to become cleared,
            or set `False` to immediately return. Default is `True`.
        :param timeout_s: Timeout waiting for storage to become cleared.
            `None` = no timeout is enforced (default). Not used if `wait=False`.
        :param poll_interval_s: Polling interval at which to check while waiting
            if storage is cleared (default is every 0.25 seconds). Not used if `wait=False`.
        """
        self.http.post(
            path=f"/pipelines/{pipeline_name}/clear",
        )

        if not wait:
            return

        start = time.monotonic()
        wait_for_clear = LongOperationWarning(
            logger,
            lambda elapsed: (
                f"still clearing {pipeline_name}, waited {elapsed:.1f} seconds"
            ),
            lambda elapsed: (
                f"{pipeline_name} storage cleared after {elapsed:.1f} seconds"
            ),
        )
        while True:
            if timeout_s is not None and time.monotonic() - start > timeout_s:
                raise FelderaTimeoutError(
                    f"timeout error: pipeline '{pipeline_name}' did not clear storage in {timeout_s} seconds"
                )
            status = self.get_pipeline(
                pipeline_name, PipelineFieldSelector.STATUS
            ).storage_status

            if status == "Cleared":
                wait_for_clear.done()
                return

            wait_for_clear.check()
            time.sleep(poll_interval_s)

    def start_transaction(self, pipeline_name: str) -> int:
        """
        Start a new transaction and return its ID.

        `start_transaction_response` is a better choice because it also
        returns the pipeline's `incarnation_uuid`, which lets
        `commit_transaction` detect a pipeline restart.

        :param pipeline_name: The name of the pipeline.
        """

        return int(self.start_transaction_response(pipeline_name)["transaction_id"])

    def start_transaction_response(self, pipeline_name: str) -> dict:
        """
        Start a new transaction, returning the full response.

        :param pipeline_name: The name of the pipeline.
        :return: dict with `transaction_id` and `incarnation_uuid`, the
            latter identifying the pipeline process instance that started the
            transaction; pass both to `commit_transaction`.  Transaction IDs
            start again when the pipeline restarts, so `incarnation_uuid`
            prevents a commit of another transaction with the same ID.
        """

        return self.http.post(
            path=f"/pipelines/{pipeline_name}/start_transaction",
        )

    def advance_clock(
        self,
        pipeline_name: str,
        delta_ms: Optional[int] = None,
    ) -> Dict[str, int | str]:
        """
        Advance the externally-driven `NOW()` clock and return its new value.

        Requires `dev_tweaks.now_http_driven = True` on the pipeline.  The
        clock is forward-only.

        :param pipeline_name: The name of the pipeline.

        :param delta_ms: Milliseconds to add to `NOW()`.  ``0`` reads the
            current value without moving the clock; ``None`` (the default)
            advances by one ``clock_resolution`` (one configured tick).
            Must be non-negative.  Non-zero values round up to the next
            ``clock_resolution`` boundary, so a sub-resolution delta still
            moves the clock by one full tick.

        The returned ``now_ms`` is the value the worker will emit on its
        next pipeline step; queries against materialized views may
        observe the previous ``NOW()`` until that step completes.  Poll
        the view if you need read-after-write semantics.

        :return: A dict ``{"now_ms": <int>, "now": <RFC 3339 str>}``.

        :raises FelderaAPIError: If the clock is not in http-driven mode,
            the body is malformed, or the pipeline is not running.
        """

        return self.http.post(
            path=f"/pipelines/{pipeline_name}/clock/advance",
            body={"delta_ms": delta_ms},
        )

    def pipeline_diff(
        self,
        pipeline_name: str,
        program_code: Optional[str] = None,
        runtime_version: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Compute the diff between the pipeline's current program and a proposed
        new version, without modifying or restarting the pipeline.

        The diff lists the tables, views, and connectors that would be added,
        removed, or modified. It is the same diff shown when approving changes
        during bootstrapping, so it lets you preview the effect of a change
        before applying it.

        The baseline is the pipeline's currently configured program compiled
        with its runtime, not necessarily the program in the latest checkpoint
        (which may have been produced by a different program or runtime).

        :param pipeline_name: The name of the pipeline.

        :param program_code: New SQL program code to compare against. If
            ``None`` (the default), the pipeline's current program code is used.

        :param runtime_version: Runtime version to compile the new program with:
            a version tag (``vX.Y.Z``) or a 40-character git SHA. If ``None``
            (the default), the platform's default runtime is used.

        :return: The pipeline diff as a dict (see the ``PipelineDiff`` schema).

        :raises FelderaAPIError: If the current program is not compiled, the new
            program fails to compile, the change cannot be bootstrapped, or the
            compiler service is unavailable.
        """

        body: Dict[str, Any] = {}
        if program_code is not None:
            body["program_code"] = program_code
        if runtime_version is not None:
            body["runtime_version"] = runtime_version

        return self.http.post(
            path=f"/pipelines/{pipeline_name}/diff",
            body=body,
            idempotent=True,
        )

    def validate_program(
        self,
        program_code: str,
        runtime_version: Optional[str] = None,
        ir: bool = False,
    ) -> Dict[str, Any]:
        """
        Validate a SQL program by compiling it, without creating a pipeline or
        building the pipeline binary.

        Reports SQL errors and warnings and the derived schema and connectors.
        Set ``ir`` to also return the program IR (dataflow).

        A SQL compilation error is reported in the returned result (as
        ``SqlError``), not raised. ``FelderaAPIError`` is raised only for a
        system-level failure, such as an invalid runtime version or the
        compiler service being unavailable.

        :param program_code: The SQL program to validate.

        :param runtime_version: Runtime version to compile the program with: a
            version tag (``vX.Y.Z``) or a 40-character git SHA. If ``None`` (the
            default), the platform's default runtime is used.

        :param ir: Also return the program IR (dataflow) in the result.

        :return: The validation result as a dict (see the
            ``ValidateProgramResponse`` schema): one of ``{"Success": {...}}``,
            ``{"SqlError": {...}}``, or ``{"SystemError": {...}}``.
        """

        body: Dict[str, Any] = {"program_code": program_code, "ir": ir}
        if runtime_version is not None:
            body["runtime_version"] = runtime_version

        return self.http.post(
            path="/validate_program",
            body=body,
            idempotent=True,
        )

    def commit_transaction(
        self,
        pipeline_name: str,
        transaction_id: Optional[int] = None,
        wait: bool = True,
        timeout_s: Optional[float] = None,
        poll_interval_s: float = 0.5,
        incarnation_uuid: Optional[str] = None,
    ):
        """
        Commits the currently active transaction.

        :param pipeline_name: The name of the pipeline.

        :param transaction_id: If provided, the function verifies that the currently active transaction matches this ID.
            If the active transaction ID does not match, the function raises an error.

        :param wait: If True, the function blocks until the transaction either commits successfully or the timeout is reached.
            If False, the function initiates the commit and returns immediately without waiting for completion. The default value is True.

        :param timeout_s: Maximum time (in seconds) to wait for the transaction to commit when `wait` is True.
            If None, the function will wait indefinitely.

        :param poll_interval_s: Polling interval at which to check while waiting for the
            transaction to commit (default is every 0.5 seconds). Not used if `wait=False`.

        :param incarnation_uuid: The `incarnation_uuid` that `start_transaction_response` returned.
            If the pipeline restarted since then, the commit fails with `IncarnationUuidMismatch`.
            If not provided, the function uses the pipeline's incarnation when the call starts.

        :raises RuntimeError: If `transaction_id` is not provided and there is currently no transaction in progress,
            or if the pipeline restarts while the function waits for the commit.
        :raises ValueError: If the provided `transaction_id` does not match the current transaction.
            If there is no current transaction, the pipeline checks `transaction_id`: if the last commit
            request already committed it, the commit succeeds, so it is safe to call this again after a `TimeoutError`.
        :raises TimeoutError: If the transaction does not commit within the specified timeout (when `wait` is True).
        :raises FelderaAPIError: If the pipeline fails to commit a transaction.
        """

        # TODO: implement this without using /stats when we have a better pipeline status reporting API.
        stats = self.get_pipeline_stats(pipeline_name)
        metrics = stats["global_metrics"]
        current_incarnation = metrics.get("incarnation_uuid")
        if incarnation_uuid is None:
            incarnation_uuid = current_incarnation
        current_transaction_id = _open_api_transaction(metrics)

        if incarnation_uuid != current_incarnation:
            # The pipeline restarted.  Let it report `IncarnationUuidMismatch`.
            current_transaction_id = transaction_id
        elif current_transaction_id is None:
            if not transaction_id:
                raise RuntimeError(
                    "Attempting to commit a transaction, but there is no transaction in progress"
                )
            # Maybe a retry: the pipeline accepts a commit of the transaction
            # that the last commit request committed.
            current_transaction_id = transaction_id
        elif transaction_id and current_transaction_id != transaction_id:
            raise ValueError(
                f"Specified transaction id {transaction_id} doesn't match current active transaction id {current_transaction_id}"
            )

        transaction_id = current_transaction_id

        # A pipeline that knows `transaction_id` commits only that transaction,
        # and accepts a retry once the transaction is committing.
        self.http.post(
            path=f"/pipelines/{pipeline_name}/commit_transaction",
            params={
                "transaction_id": transaction_id,
                "incarnation_uuid": incarnation_uuid,
            },
            idempotent=True,
        )

        start_time = time.monotonic()

        if not wait:
            return

        wait_for_commit = LongOperationWarning(
            logger,
            lambda elapsed: (
                f"transaction {transaction_id} on {pipeline_name} "
                f"hasn't committed, waited {elapsed:.1f} seconds"
            ),
            lambda elapsed: (
                f"transaction {transaction_id} on {pipeline_name} "
                f"committed after {elapsed:.1f} seconds"
            ),
        )
        while True:
            if timeout_s is not None:
                elapsed = time.monotonic() - start_time
                if elapsed > timeout_s:
                    raise TimeoutError("Timed out waiting for transaction to commit")

            stats = self.get_pipeline_stats(pipeline_name)
            metrics = stats["global_metrics"]
            if metrics.get("incarnation_uuid") != incarnation_uuid:
                raise RuntimeError(
                    f"Pipeline {pipeline_name} restarted while transaction {transaction_id} "
                    "was committing, so the transaction might not have committed"
                )
            if not _transaction_pending(metrics, transaction_id):
                wait_for_commit.done()
                return

            wait_for_commit.check()
            time.sleep(poll_interval_s)

    def checkpoint_pipeline(self, pipeline_name: str) -> int:
        """
        Triggers checkpointing a pipeline and returns just the
        checkpoint sequence number.

        This is for backward compatibility:
        `checkpoint_pipeline_response` is a better choice because it
        allows the caller to detect that the pipeline has restarted
        (and that therefore the checkpoint needs to be triggered
        again).
        """

        return int(
            self.checkpoint_pipeline_response(pipeline_name)[
                "checkpoint_sequence_number"
            ]
        )

    def checkpoint_pipeline_response(self, pipeline_name: str) -> dict:
        """
        Triggers checkpointing a pipeline, returning the full response.

        :param pipeline_name: The name of the pipeline to checkpoint
        :return: dict with `checkpoint_sequence_number` and `incarnation_uuid`,
            the latter identifying the pipeline process instance that
            accepted the request; pass it to `checkpoint_pipeline_status` to
            detect a pipeline restart between the request and the status
            check.
        """

        return self.http.post(
            path=f"/pipelines/{pipeline_name}/checkpoint",
        )

    def checkpoint_pipeline_status(
        self, pipeline_name: str, incarnation_uuid: Optional[str] = None
    ) -> dict:
        """
        Gets the checkpoint status

        :param pipeline_name: The name of the pipeline to check the checkpoint status of.
        :param incarnation_uuid: The `incarnation_uuid` returned by the
            `checkpoint_pipeline_response` call, to allow pipeline restarts
            to be clearly reported as `IncarnationUuidMismatch`.
        """

        return self.http.get(
            path=f"/pipelines/{pipeline_name}/checkpoint_status",
            params={"incarnation_uuid": incarnation_uuid},
        )

    def sync_checkpoint(self, pipeline_name: str) -> str:
        """
        Triggers a checkpoint synchronization and returns just the
        checkpoint UUID.

        This is for backward compatibility: `sync_checkpoint_response`
        is a better choice because it allows the caller to detect that
        the pipeline has restarted (and that therefore the checkpoint
        synchronization needs to be triggered again).
        """

        return self.sync_checkpoint_response(pipeline_name)["checkpoint_uuid"]

    def sync_checkpoint_response(self, pipeline_name: str) -> dict:
        """
        Triggers a checkpoint synchronization, returning the full response.

        :param pipeline_name: Name of the pipeline whose checkpoint should be synchronized.
        :return: dict with `checkpoint_uuid` and `incarnation_uuid`, the
            latter identifying the pipeline process instance that accepted
            the request; pass it to `sync_checkpoint_status` to detect a
            pipeline restart between the request and the status check.
        """

        return self.http.post(
            path=f"/pipelines/{pipeline_name}/checkpoint/sync",
        )

    def sync_checkpoint_status(
        self, pipeline_name: str, incarnation_uuid: Optional[str] = None
    ) -> dict:
        """
        Gets the checkpoint sync status of the pipeline

        :param pipeline_name: The name of the pipeline to check the checkpoint synchronization status of.
        :param incarnation_uuid: The `incarnation_uuid` returned by the
            `sync_checkpoint_response` call this status check is for, to
            allow pipeline restarts to be clearly reported as
            `IncarnationUuidMismatch`.
        """

        return self.http.get(
            path=f"/pipelines/{pipeline_name}/checkpoint/sync_status",
            params={"incarnation_uuid": incarnation_uuid},
        )

    def push_to_pipeline(
        self,
        pipeline_name: str,
        table_name: str,
        format: str,
        data: list[list | str | dict] | dict | str,
        array: bool = False,
        force: bool = False,
        update_format: str = "raw",
        json_flavor: Optional[str] = None,
        serialize: bool = True,
        wait: bool = True,
        wait_timeout_s: Optional[float] = None,
        connector_metadata: Optional[Mapping[str, Any]] = None,
    ) -> str:
        """
        Insert data into a pipeline

        :param pipeline_name: The name of the pipeline
        :param table_name: The name of the table
        :param format: The format of the data, either "json" or "csv"
        :param array: True if updates in this stream are packed into JSON arrays, used in conjunction with the
            "json" format

        :param force: If True, the data will be inserted even if the pipeline is paused
        :param update_format: JSON data change event format, used in conjunction with the "json" format,
            the default value is "insert_delete", other supported formats: "debezium", "raw"
        :param json_flavor: JSON encoding used for individual table records, the default value is "default", other supported encodings:
            "debezium_mysql", "snowflake", "kafka_connect_json_converter", "pandas"
        :param data: The data to insert
        :param serialize: If True, the data will be serialized to JSON. True by default
        :param wait: If True, blocks until this input has been processed by the pipeline
        :param wait_timeout_s: The timeout in seconds to wait for this set of
            inputs to be processed by the pipeline. None by default
        :param connector_metadata: Connector metadata for every record of this request,
            as a dict of attribute names to values. ``CONNECTOR_METADATA()`` returns it
            for the records. None by default.

        :returns: The completion token to this input.
        """

        if format not in ["json", "csv"]:
            raise ValueError("format must be either 'json' or 'csv'")

        if update_format not in ["insert_delete", "debezium", "raw"]:
            raise ValueError(
                "update_format must be one of 'insert_delete', 'debezium', 'raw'"
            )

        if json_flavor is not None and json_flavor not in [
            "default",
            "debezium_mysql",
            "snowflake",
            "kafka_connect_json_converter",
            "pandas",
        ]:
            raise ValueError(
                "json_flavor must be one of 'default', 'debezium_mysql', 'snowflake', 'kafka_connect_json_converter', 'pandas'"
            )

        if connector_metadata is not None and not isinstance(
            connector_metadata, Mapping
        ):
            raise ValueError(
                "connector_metadata must be a dict of attribute names to values"
            )

        if update_format == "insert_delete":
            if array:
                for datum in data:
                    _validate_no_none_keys_in_map(datum.get("insert", {}))
                    _validate_no_none_keys_in_map(datum.get("delete", {}))
            else:
                data: Mapping[str, Any] = data
                _validate_no_none_keys_in_map(data.get("insert", {}))
                _validate_no_none_keys_in_map(data.get("delete", {}))
        else:
            _validate_no_none_keys_in_map(data)

        # python sends `True` which isn't accepted by the backend
        array: str = _prepare_boolean_input(array)
        force: str = _prepare_boolean_input(force)

        params = {
            "force": force,
            "format": format,
        }

        if format == "json":
            params["array"] = array
            params["update_format"] = update_format

        if json_flavor is not None:
            params["json_flavor"] = json_flavor

        if connector_metadata is not None:
            params["connector_metadata"] = json.dumps(connector_metadata)

        content_type = "application/json"

        if format == "csv":
            content_type = "text/csv"
            data = bytes(str(data), "utf-8")

        resp = self.http.post(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/ingress/{quote(table_name, safe='')}",
            params=params,
            content_type=content_type,
            body=data,
            serialize=serialize,
        )

        token = resp.get("token")
        if token is None:
            raise FelderaAPIError("response did not contain a completion token", resp)

        if not wait:
            return token

        self.wait_for_token(pipeline_name, token, timeout_s=wait_timeout_s)

        return token

    def completion_status(self, pipeline_name: str, token: str) -> Mapping[str, Any]:
        """
        Returns the status of a completion token as the pipeline reports it:
        a mapping with `status`, either `complete` or `inprogress`, and
        `step`, the number of steps the pipeline completes before the token
        is complete, or `None` while the token's records wait to be ingested.

        :param pipeline_name: The name of the pipeline
        :param token: The token to check for completion
        """

        params = {
            "token": token,
        }

        resp = self.http.get(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/completion_status",
            params=params,
        )

        if resp.get("status") is None:
            raise FelderaAPIError(
                f"got empty status when checking for completion status for token: {token}",
                resp,
            )

        return resp

    def completion_token_processed(self, pipeline_name: str, token: str) -> bool:
        """
        Check whether the pipeline has finished processing all inputs received from the connector before
        the token was generated.

        :param pipeline_name: The name of the pipeline
        :param token: The token to check for completion
        :return: True if the pipeline has finished processing all inputs represented by the token, False otherwise
        """

        status: str = self.completion_status(pipeline_name, token)["status"]
        return status.lower() == "complete"

    def wait_for_token(
        self, pipeline_name: str, token: str, timeout_s: Optional[float] = None
    ):
        """
        Blocks until all records represented by this completion token have
        been processed.

        :param pipeline_name: The name of the pipeline
        :param token: The token to check for completion
        :param timeout_s: The amount of time in seconds to wait for the pipeline
            to process these records.
        """

        start = time.monotonic()
        end = start + timeout_s if timeout_s else None
        initial_backoff = 0.1
        max_backoff = 5
        exponent = 1.2
        retries = 0
        wait_for_token_processed = LongOperationWarning(
            logger,
            lambda elapsed: (
                f"still waiting for inputs represented by {token} "
                f"to be processed, waited {elapsed:.1f} seconds"
            ),
            lambda elapsed: (
                f"inputs represented by {token} processed after {elapsed:.1f} seconds"
            ),
        )

        while True:
            if end:
                if time.monotonic() > end:
                    raise FelderaTimeoutError(
                        f"timeout error: pipeline '{pipeline_name}' did not"
                        + f" process records represented by token {token} within"
                        + f" {timeout_s}"
                    )

            if self.completion_token_processed(pipeline_name, token):
                wait_for_token_processed.done()
                break

            wait_for_token_processed.check()

            retries += 1
            backoff = min(max_backoff, initial_backoff * (exponent**retries))

            time.sleep(backoff)

    def listen_to_pipeline(
        self,
        pipeline_name: str,
        table_name: str,
        format: str,
        send_snapshot: Optional[bool] = None,
        backpressure: bool = True,
        array: bool = False,
        timeout: Optional[float] = None,
        case_sensitive: bool = False,
    ):
        """
        Listen for updates to views for pipeline, yields the chunks of data

        :param pipeline_name: The name of the pipeline
        :param table_name: The name of the table to listen to
        :param format: The format of the data, either "json" or "csv"
        :param send_snapshot: When True, the connector delivers a full snapshot
            of the materialized view before streaming incremental updates. The
            view must be materialized. Defaults to False.
        :param backpressure: When the flag is True (the default), this method waits for the consumer to receive each
            chunk and blocks the pipeline if the consumer cannot keep up. When this flag is False, the pipeline drops
            data chunks if the consumer is not keeping up with its output. This prevents a slow consumer from slowing
            down the entire pipeline.
        :param array: Set True to group updates in this stream into JSON arrays, used in conjunction with the
            "json" format, the default value is False

        :param timeout: The amount of time in seconds to listen to the stream for
        :param case_sensitive: True if the table name is case sensitive or a reserved keyword, False by default
        """

        params = {
            "format": format,
            "backpressure": _prepare_boolean_input(backpressure),
        }

        if send_snapshot is not None:
            params["send_snapshot"] = _prepare_boolean_input(send_snapshot)

        if format == "json":
            params["array"] = _prepare_boolean_input(array)

        table_name = f'"{table_name}"' if case_sensitive else table_name

        resp: requests.Response = self.http.post(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/egress/{quote(table_name, safe='')}",
            params=params,
            stream=True,
            idempotent=True,
        )

        end = time.monotonic() + timeout if timeout else None

        def generator():
            # Using the default chunk size below makes `iter_lines` extremely
            # inefficient when dealing with long lines.
            for chunk in resp.iter_lines(chunk_size=50000000):
                if end and time.monotonic() > end:
                    break
                if chunk:
                    yield json.loads(chunk, parse_float=Decimal)

        return generator

    def query_as_text(
        self, pipeline_name: str, query: str
    ) -> Generator[str, None, None]:
        """
        Executes an ad-hoc query on the specified pipeline and returns a generator that yields lines of the table.

        :param pipeline_name: The name of the pipeline to query.
        :param query: The SQL query to be executed.
        :return: A generator yielding the query result in tabular format, one line at a time.
        """
        params = {
            "pipeline_name": pipeline_name,
            "sql": query,
            "format": "text",
        }

        resp = self.http.get(
            path=f"/pipelines/{pipeline_name}/query",
            params=params,
            stream=True,
        )

        chunk: bytes
        for chunk in resp.iter_lines(chunk_size=50000000):
            if chunk:
                yield chunk.decode("utf-8")

    def query_as_hash(self, pipeline_name: str, query: str) -> str:
        """
        Executes an ad-hoc query on the specified pipeline and returns a hash of the result.

        :param pipeline_name: The name of the pipeline to query.
        :param query: The SQL query to be executed.
        :return: A string containing the hash of the query result.
        """
        params = {
            "pipeline_name": pipeline_name,
            "sql": query,
            "format": "hash",
        }

        resp = self.http.get(
            path=f"/pipelines/{pipeline_name}/query",
            params=params,
            stream=False,
        )
        return resp

    def query_as_parquet(self, pipeline_name: str, query: str, path: str):
        """
        Executes an ad-hoc query on the specified pipeline and saves the result to a parquet file.
        If the extension isn't `parquet`, it will be automatically appended to `path`.

        :param pipeline_name: The name of the pipeline to query.
        :param query: The SQL query to be executed.
        :param path: The path including the file name to save the resulting parquet file in.
        """

        params = {
            "pipeline_name": pipeline_name,
            "sql": query,
            "format": "parquet",
        }

        resp = self.http.get(
            path=f"/pipelines/{pipeline_name}/query",
            params=params,
            stream=True,
        )

        path: pathlib.Path = pathlib.Path(path)

        ext = ".parquet"
        if path.suffix != ext:
            path = path.with_suffix(ext)

        file = open(path, "wb")

        chunk: bytes
        for chunk in resp.iter_content(chunk_size=1024):
            if chunk:
                file.write(chunk)
        file.close()

    def query_as_arrow(
        self, pipeline_name: str, query: str
    ) -> Generator[pa.RecordBatch, None, None]:
        """
        Executes an ad-hoc query on the specified pipeline and returns the result
        as a generator that yields PyArrow RecordBatches.

        Arrow IPC preserves SQL type fidelity that the JSON format cannot:
        integers wider than 53 bits, ``MAP`` keys that are not strings, and
        result sets where two columns share a name. Prefer this method over
        :meth:`.query_as_json` when programmatically inspecting results.

        :param pipeline_name: The name of the pipeline to query.
        :param query: The SQL query to be executed.
        :return: A generator that yields each query batch as a ``pyarrow.RecordBatch``.
        """
        params = {
            "pipeline_name": pipeline_name,
            "sql": query,
            "format": "arrow_ipc",
        }
        resp: requests.Response = self.http.get(
            path=f"/pipelines/{pipeline_name}/query",
            params=params,
            stream=True,
        )

        try:
            with pyarrow.ipc.open_stream(resp.raw) as reader:
                for batch in reader:
                    yield batch
        finally:
            resp.close()

    def _query_json_stream(
        self, pipeline_name: str, query: str
    ) -> Generator[Mapping[str, Any], None, None]:
        """Internal JSON streaming used by both `query_as_json` and the
        higher-level dict-returning APIs. Does not emit a deprecation
        warning so callers within Feldera can keep delegating to it
        without making user code noisy."""
        params = {
            "pipeline_name": pipeline_name,
            "sql": query,
            "format": "json",
        }

        resp = self.http.get(
            path=f"/pipelines/{pipeline_name}/query",
            params=params,
            stream=True,
        )

        for chunk in resp.iter_lines(chunk_size=1024):
            if chunk:
                yield json.loads(chunk, parse_float=Decimal)

    def query_as_json(
        self, pipeline_name: str, query: str
    ) -> Generator[Mapping[str, Any], None, None]:
        """
        Executes an ad-hoc query on the specified pipeline and returns the result as a generator that yields
        rows of the query as Python dictionaries.

        Finite floating-point numbers are decoded with ``decimal.Decimal``
        so the digits printed on the JSON line round-trip exactly. JSON
        cannot represent ``NaN``, ``Infinity`` or ``-Infinity``; the
        server emits those as ``null`` and they arrive here as ``None``.

        .. deprecated::
            The JSON format coerces numbers to ``f64`` (losing precision for
            wide integers), drops ``NaN`` and infinities, cannot represent
            SQL ``MAP`` keys that are not strings, and silently drops
            result columns that share a name. Use
            :meth:`.query_as_arrow` instead. See
            https://github.com/feldera/feldera/issues/4219.

        :param pipeline_name: The name of the pipeline to query.
        :param query: The SQL query to be executed.
        :return: A generator that yields each row of the result as a Python dictionary, deserialized from JSON.
        """
        warnings.warn(
            "query_as_json is deprecated; switch to query_as_arrow for "
            "type-faithful results. See "
            "https://github.com/feldera/feldera/issues/4219.",
            DeprecationWarning,
            stacklevel=2,
        )
        yield from self._query_json_stream(pipeline_name, query)

    def input_connector_stats(
        self, pipeline_name: str, table_name: str, connector_name: str
    ) -> dict:
        """
        Get the status of the specified input connector.
        """
        return self.http.get(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/tables/{quote(table_name, safe='')}/connectors/{quote(connector_name, safe='')}/stats"
        )

    def output_connector_stats(
        self, pipeline_name: str, view_name: str, connector_name: str
    ) -> dict:
        """
        Get the status of the specified output connector.
        """
        return self.http.get(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/views/{quote(view_name, safe='')}/connectors/{quote(connector_name, safe='')}/stats"
        )

    def pause_input_connector(
        self, pipeline_name: str, table_name: str, connector_name: str
    ):
        """
        Pause the specified input connector.

        A paused input connector stops fetching data from its source. All
        connectors are RUNNING by default.

        Refer to the connector documentation for more information:
        <https://docs.feldera.com/connectors/orchestration#input-connectors>

        :param pipeline_name: The name of the pipeline.
        :param table_name: The name of the table associated with this connector.
        :param connector_name: The name of the connector.

        :raises FelderaAPIError: If the connector cannot be found, or if the pipeline is not running.
        """

        self.http.post(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/tables/{quote(table_name, safe='')}/connectors/{quote(connector_name, safe='')}/pause",
            idempotent=True,
        )

    def start_input_connector(
        self, pipeline_name: str, table_name: str, connector_name: str
    ):
        """
        Start (resume) the specified input connector.

        Refer to the connector documentation for more information:
        <https://docs.feldera.com/connectors/orchestration#input-connectors>

        :param pipeline_name: The name of the pipeline.
        :param table_name: The name of the table associated with this connector.
        :param connector_name: The name of the connector.

        :raises FelderaAPIError: If the connector cannot be found, or if the pipeline is not running.
        """

        self.http.post(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/tables/{quote(table_name, safe='')}/connectors/{quote(connector_name, safe='')}/start",
            idempotent=True,
        )

    def input_connector_command(
        self,
        pipeline_name: str,
        table_name: str,
        connector_name: str,
        command: Mapping[str, Any],
        idempotent: bool = False,
    ) -> Any:
        """
        Send a command to the specified input connector and return its result.

        A command is a JSON document that the connector interprets. The
        documentation of each connector lists the commands that it supports.
        For example, a Delta Lake input connector with ``transaction_mode:
        manual`` reads the table up to version 7 in one transaction after
        ``{"set_target_version": 7}``.

        :param pipeline_name: The name of the pipeline.
        :param table_name: The name of the table associated with this connector.
        :param connector_name: The name of the connector.
        :param command: The command.
        :param idempotent: True if the command is safe to repeat. The client
            then sends the command again after a failure that leaves its
            outcome unknown, such as a dropped connection or a 503 response.
            Otherwise the client raises the error of such a failure.
        :return: The result of the command, as the connector defines it.

        :raises FelderaAPIError: If the connector cannot be found, if the
            pipeline is not running, or if the connector does not support the
            command or cannot execute it in its current state.
        """

        return self.http.post(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/tables/{quote(table_name, safe='')}/connectors/{quote(connector_name, safe='')}/command",
            body=command,
            idempotent=idempotent,
        )

    def pause_connector(self, pipeline_name, table_name, connector_name):
        """
        Pause the specified input connector.

        .. deprecated::
            Use :meth:`.pause_input_connector`, which names the kind of
            connector it acts on, like :meth:`.pause_output_connector`.
        """
        warnings.warn(
            "pause_connector is deprecated; use pause_input_connector.",
            DeprecationWarning,
            stacklevel=2,
        )
        self.pause_input_connector(pipeline_name, table_name, connector_name)

    def resume_connector(
        self, pipeline_name: str, table_name: str, connector_name: str
    ):
        """
        Start (resume) the specified input connector.

        .. deprecated::
            Use :meth:`.start_input_connector`, which names the kind of
            connector it acts on, like :meth:`.start_output_connector`.
        """
        warnings.warn(
            "resume_connector is deprecated; use start_input_connector.",
            DeprecationWarning,
            stacklevel=2,
        )
        self.start_input_connector(pipeline_name, table_name, connector_name)

    def pause_output_connector(
        self, pipeline_name: str, view_name: str, connector_name: str
    ):
        """
        Pause the specified output connector.

        A paused output connector discards the output it receives instead of
        writing it to its sink. Output produced while the connector is paused is
        gone for good. All connectors are RUNNING by default.

        Refer to the connector documentation for more information:
        <https://docs.feldera.com/connectors/orchestration#output-connectors>

        :param pipeline_name: The name of the pipeline.
        :param view_name: The name of the view associated with this connector.
        :param connector_name: The name of the connector.

        :raises FelderaAPIError: If the connector cannot be found, or if the pipeline is not running.
        """

        self.http.post(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/views/{quote(view_name, safe='')}/connectors/{quote(connector_name, safe='')}/pause",
            idempotent=True,
        )

    def start_output_connector(
        self, pipeline_name: str, view_name: str, connector_name: str
    ):
        """
        Start (resume) the specified output connector.

        The connector resumes with the output the pipeline produces from this
        point on; output produced while it was paused is not replayed.

        Refer to the connector documentation for more information:
        <https://docs.feldera.com/connectors/orchestration#output-connectors>

        :param pipeline_name: The name of the pipeline.
        :param view_name: The name of the view associated with this connector.
        :param connector_name: The name of the connector.

        :raises FelderaAPIError: If the connector cannot be found, or if the pipeline is not running.
        """

        self.http.post(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/views/{quote(view_name, safe='')}/connectors/{quote(connector_name, safe='')}/start",
            idempotent=True,
        )

    def get_config(self) -> FelderaConfig:
        """
        Retrieves the general Feldera server configuration.
        """

        resp = self.http.get(path="/config")

        return FelderaConfig(resp)

    def create_api_key(self, name: str, role: str = "write") -> dict:
        """
        Create a new API key with the specified name and role.

        The generated API key is returned in the response and cannot be retrieved
        again later, so store it securely.

        :param name: The API key name to create.
        :param role: The role the key carries, ``"read"`` or ``"write"``. The
            role may not exceed the caller's own role, and ``admin``/``owner``
            are never issuable as API keys. Defaults to ``"write"`` to preserve
            the read+write access earlier SDK versions granted implicitly.
        :returns: A dict with keys: `id` (UUID string), `name`, and `api_key`.
        :raises FelderaAPIError: If a key with the same name already exists, or
            the requested role exceeds the caller's role.
        """

        if not name:
            raise ValueError("API key name must be a non-empty string")
        if role not in ("read", "write"):
            raise ValueError("API key role must be 'read' or 'write'")

        return self.http.post(
            path="/api_keys",
            body={"name": name, "role": role},
        )

    def list_api_keys(self) -> List[dict]:
        """
        List the API keys of the current tenant.

        The key itself is only ever returned by :meth:`create_api_key`.

        :returns: A list of dicts with keys `id`, `name` and `role`.
        """
        return self.http.get(path="/api_keys")

    def get_api_key(self, name: str) -> dict:
        """
        Retrieve the metadata of an API key by name.

        :param name: The API key name.
        :returns: A dict with keys `id`, `name` and `role`.
        :raises FelderaAPIError: If there is no API key with this name.
        """
        if not name:
            raise ValueError("API key name must be a non-empty string")
        # The endpoint answers with a one-element list.
        return self.http.get(path=f"/api_keys/{quote(name, safe='')}")[0]

    def delete_api_key(self, name: str) -> None:
        """
        Delete an API key by name, which revokes it.

        :param name: The API key name.
        :raises FelderaAPIError: If there is no API key with this name.
        """
        if not name:
            raise ValueError("API key name must be a non-empty string")
        self.http.delete(path=f"/api_keys/{quote(name, safe='')}")

    def list_tenants(self) -> List[dict]:
        """
        List every tenant in the installation. Platform owners only.

        :returns: A list of dicts each describing a tenant (`id`, `name`,
                  `initial_provider`).
        """
        return self.http.get(path="/tenants")

    def get_tenant(self, tenant: str) -> dict:
        """
        Retrieve a single tenant by name or identifier. Platform owners only.

        A selector that parses as a UUID is looked up by tenant identifier,
        otherwise by name.

        :param tenant: The tenant's name or identifier (UUID).
        :returns: A dict describing the tenant (`id`, `name`,
                  `initial_provider`).
        :raises FelderaAPIError: If no tenant matches the selector.
        """
        if not tenant:
            raise ValueError("Tenant selector must be a non-empty string")
        return self.http.get(path=f"/tenants/{quote(tenant, safe='')}")

    def create_tenant(self, name: str) -> dict:
        """
        Create a tenant, or return it if one with this name already exists.
        Platform owners only.

        A login resolves its tenant by name, so a user whose identity provider
        asserts this name lands in the tenant created here.

        :param name: The name of the tenant.
        :returns: A dict describing the tenant (`id`, `name`,
                  `initial_provider`).
        """
        if not name:
            raise ValueError("Tenant name must be a non-empty string")
        return self.http.post(path="/tenants", body={"name": name})

    def rename_tenant(
        self, tenant_id: str, name: str, displace_existing: bool = False
    ) -> dict:
        """
        Rename a tenant. Platform owners only.

        A login resolves its tenant by name, so the new name decides which users
        arrive in this tenant. Renaming a tenant to a name its provider no longer
        asserts sends those users to a new, empty tenant on their next request.

        :param tenant_id: Identifier of the tenant to rename.
        :param name: The new name.
        :param displace_existing: Take the name from the tenant that currently
                                  holds it, which is renamed to `<name> (<id>)`
                                  and keeps everything it had. Needed to recover
                                  a tenant no login reaches, because every
                                  request re-creates the name its token
                                  resolves.
        :returns: A dict whose `displaced` key describes the tenant that gave up
                  the name, or is `None` when the name was free.
        :raises FelderaAPIError: If the name is taken and `displace_existing` is
                                 not set.
        """
        if not name:
            raise ValueError("Tenant name must be a non-empty string")
        return self.http.patch(
            path=f"/tenants/{quote(tenant_id, safe='')}",
            body={"name": name, "displace_existing": displace_existing},
        )

    def delete_tenant(self, tenant_id: str) -> None:
        """
        Delete a tenant. Platform owners only.

        The tenant must hold no pipelines, API keys or OIDC trust
        relationships; delete those first.

        :param tenant_id: Identifier of the tenant to delete.
        :raises FelderaAPIError: If the tenant still holds any of the above.
        """
        self.http.delete(path=f"/tenants/{quote(tenant_id, safe='')}")

    def list_tenant_members(self) -> List[dict]:
        """
        List the members of the current tenant and their roles. Requires the
        `admin` role.

        :returns: A list of dicts each describing a member (`user_id`,
                  `provider`, `subject`, `role`, and, when known, `email`,
                  `email_verified`, `display_name` and `origin`).
        """
        return self.http.get(path="/tenant/users")

    def add_tenant_member(
        self, subject: str, role: str, email: Optional[str] = None
    ) -> dict:
        """
        Add a member to the current tenant by identity, before the user's
        first login. Requires the `admin` role.

        :param subject: The user's OIDC subject (the `sub` claim of their
                        tokens).
        :param role: The role to grant: ``"read"``, ``"write"`` or
                     ``"admin"``. It may not exceed the caller's own role.
        :param email: (Optional) Email shown in the member list.
        :returns: A dict with the new member's `user_id`.
        """
        if not subject:
            raise ValueError("Member subject must be a non-empty string")
        if role not in ("read", "write", "admin"):
            raise ValueError("Member role must be 'read', 'write' or 'admin'")
        body: dict = {"subject": subject, "role": role}
        if email is not None:
            body["email"] = email
        return self.http.post(path="/tenant/users", body=body)

    def set_tenant_member_role(self, user_id: str, role: str) -> None:
        """
        Change a member's role in the current tenant. Requires the `admin`
        role.

        :param user_id: The member's `user_id`, as listed by
                        :meth:`list_tenant_members`.
        :param role: The new role: ``"read"``, ``"write"`` or ``"admin"``. It
                     may not exceed the caller's own role.
        :raises FelderaAPIError: If the user is not a member of the tenant.
        """
        if role not in ("read", "write", "admin"):
            raise ValueError("Member role must be 'read', 'write' or 'admin'")
        self.http.put(
            path=f"/tenant/users/{quote(user_id, safe='')}", body={"role": role}
        )

    def remove_tenant_member(self, user_id: str) -> None:
        """
        Remove a member from the current tenant. Requires the `admin` role.

        This drops their role now, but if the identity provider still grants
        them the tenant, they are added again on their next login. Revoke
        access at the provider to lock them out completely.

        :param user_id: The member's `user_id`, as listed by
                        :meth:`list_tenant_members`.
        :raises FelderaAPIError: If the user is not a member of the tenant.
        """
        self.http.delete(path=f"/tenant/users/{quote(user_id, safe='')}")

    def list_oidc_trust(self) -> List[dict]:
        """
        List the OIDC trust relationships configured for the current tenant.

        :returns: A list of dicts each describing a trust relationship
                  (`id`, `name`, `description`, `issuer`, `subject`,
                  `audience`, `role`).
        """
        return self.http.get(path="/oidc_trust")

    def get_oidc_trust(self, name: str) -> dict:
        """
        Retrieve a single OIDC trust relationship by name.

        :param name: Trust relationship name.
        """
        return self.http.get(path=f"/oidc_trust/{quote(name, safe='')}")

    def create_oidc_trust(
        self,
        name: str,
        issuer: str,
        subject: str,
        audience: Optional[str] = None,
        description: Optional[str] = None,
        role: Optional[str] = None,
    ) -> dict:
        """
        Register a new OIDC trust relationship.

        Any JWT signed by `issuer` whose `sub` claim matches `subject`
        (and, if specified, `aud` claim matches `audience`) is authorized
        to act in the current tenant with the granted `role`. `*` is a
        wildcard in `subject` and `audience`.

        :param name: Unique name within the tenant.
        :param issuer: Issuer URL exactly as it appears in the `iss` claim.
        :param subject: Pattern matched against the JWT `sub` claim.
        :param audience: Pattern matched against the JWT `aud` claim. Omit
                         to skip audience matching.
        :param description: Free-text description.
        :param role: Role granted to a matching token: `read`, `write` or
                     `admin`, capped at the caller's role. Defaults to `read`
                     server-side when omitted.
        :returns: A dict with keys `id` and `name`.
        :raises FelderaAPIError: If `name` is already in use or fields are
                                 invalid.
        """
        if not name:
            raise ValueError("Trust relationship name must be a non-empty string")
        if not issuer:
            raise ValueError("`issuer` must be a non-empty string")
        if not subject:
            raise ValueError("`subject` must be a non-empty string")
        body: Dict[str, Any] = {
            "name": name,
            "issuer": issuer,
            "subject": subject,
        }
        if audience is not None:
            body["audience"] = audience
        if description is not None:
            body["description"] = description
        if role is not None:
            body["role"] = role
        return self.http.post(path="/oidc_trust", body=body)

    def delete_oidc_trust(self, name: str) -> None:
        """
        Delete an OIDC trust relationship by name.
        """
        self.http.delete(path=f"/oidc_trust/{quote(name, safe='')}")

    def get_pipeline_support_bundle(
        self,
        pipeline_name: str,
        params: Optional[Dict[str, Any]] = None,
        retry: bool = False,
    ) -> bytes:
        """
        Generate a support bundle containing diagnostic information from a pipeline.

        This endpoint collects various diagnostic data from the pipeline including
        circuit profile, heap profile, metrics, logs, stats, and connector statistics,
        and packages them into a single ZIP file for support purposes.

        :param pipeline_name: The name of the pipeline
        :param params: Optional query parameters to control data collection
        :param retry: Whether to retry after a failure that can come late,
            such as a gateway timeout or a dropped connection. A bundle that
            collects new data is slow and loads the pipeline, so pass True
            only with `collect=false` in `params`.
        :return: The support bundle as bytes (ZIP file)
        :raises FelderaAPIError: If the pipeline does not exist or if there's an error
        """

        resp = self.http.get(
            path=f"/pipelines/{pipeline_name}/support_bundle",
            params=params,
            stream=True,
            idempotent=retry,
        )

        no_user_data = (params or {}).get("no_user_data")
        if (no_user_data is True or no_user_data == "true") and resp.headers.get(
            "feldera-no-user-data"
        ) != "true":
            resp.close()
            raise FelderaError(
                "The Feldera instance does not support `no_user_data`. "
                "The SDK did not return the bundle, because it can contain user data. "
                "Upgrade the instance, or get the bundle without `no_user_data`."
            )

        buffer = bytearray()
        for chunk in resp.iter_content(chunk_size=1024):
            if chunk:
                buffer += chunk

        return bytes(buffer)

    def start_samply_profile(self, pipeline_name: str, duration: int):
        """
        Start the profiling this pipeline with samply.

        :param pipeline_name: The name of the pipeline
        :param duration: The duration of the profile in seconds, from 1 to 300 (default: 30)
        :raises FelderaAPIError: If the pipeline does not exist or if there's an error
        """

        if duration <= 0:
            raise ValueError("Duration must be a positive integer")

        params = {"duration_secs": duration}

        self.http.post(
            path=f"/pipelines/{pipeline_name}/samply_profile",
            params=params,
        )

    def get_samply_profile(self, pipeline_name: str) -> bytes:
        """
        Get the most recent available samply profile for the given pipeline.

        :param pipeline_name: The name of the pipeline
        :return: The samply profile as bytes (GZIP file)
        :raises FelderaAPIError: If the pipeline does not exist or if there's an error
        """

        resp = self.http.get(
            path=f"/pipelines/{pipeline_name}/samply_profile",
            stream=True,
        )

        buffer = bytearray()
        for chunk in resp.iter_content(chunk_size=1024):
            if chunk:
                buffer += chunk

        return bytes(buffer)

    def generate_completion_token(
        self, pipeline_name: str, table_name: str, connector_name: str
    ) -> str:
        """
        Generate a completion token that can be passed to :meth:`.FelderaClient.completion_token_processed` to
        check whether the pipeline has finished processing all inputs received from the connector before
        the token was generated.

        :param pipeline_name: The name of the pipeline
        :param table_name: The name of the table associated with this connector.
        :param connector_name: The name of the connector.

        :raises FelderaAPIError: If the connector cannot be found, or if the pipeline is not running.
        """

        resp = self.http.get(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/tables/{quote(table_name, safe='')}/connectors/{quote(connector_name, safe='')}/completion_token",
        )

        token: str | None = resp.get("token")

        if token is None:
            raise ValueError(
                "got invalid response from feldera when generating completion token"
            )

        return token

    def get_cluster_events(self) -> list[dict]:
        """
        Retrieves all cluster events (status fields only).

        :returns: List of cluster events.
        """
        return self.http.get(path="/cluster/events")

    def get_cluster_event(self, event_id: str, selector: str = "status") -> dict:
        """
        Retrieves a specific cluster event.

        :param event_id: Identifier (UUID) of the event to retrieve, or `latest` for the latest event.
        :param selector: (Optional) Limit the returned fields. Valid values: "all", "status" (default).

        :returns: Event (fields limited based on selector).
        """
        # Selector of fields
        if selector not in ["all", "status"]:
            raise ValueError(f"invalid selector: {selector}")

        # Issue request and return response
        return self.http.get(path=f"/cluster/events/{event_id}?selector={selector}")

    def rebalance_pipeline(self, pipeline_name: str):
        self.http.post(path=f"/pipelines/{pipeline_name}/rebalance")

    def start_compaction_pipeline(self, pipeline_name: str):
        self.http.post(path=f"/pipelines/{pipeline_name}/start_compaction")

    def get_checkpoints(self, pipeline_name: str):
        return self.http.get(path=f"/pipelines/{pipeline_name}/checkpoints")

    def get_remote_checkpoints(self, pipeline_name: str) -> list[dict]:
        """List checkpoints available in the configured remote object storage."""
        return self.http.get(path=f"/pipelines/{pipeline_name}/checkpoints/remote")

    def get_pipeline_events(
        self, pipeline_name: str, *, selector: str = "status"
    ) -> list[dict]:
        """
        Retrieves all pipeline events (status fields only).

        :param pipeline_name: Name of the pipeline.
        :param selector: (Optional) Limit the returned fields. Valid values: "all", "status" (default).

        :returns: List of pipeline events.
        """
        # Selector of fields
        if selector not in ["all", "status"]:
            raise ValueError(
                f'invalid selector: {selector} (must be either "all" or "status")'
            )

        # Issue request and return response
        return self.http.get(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/events?selector={selector}"
        )

    def get_pipeline_event(
        self, pipeline_name: str, event_id: str, *, selector: str = "status"
    ) -> dict:
        """
        Retrieves a specific pipeline event.

        :param pipeline_name: Name of the pipeline.
        :param event_id: Identifier (UUID) of the event to retrieve, or `latest` for the latest event.
        :param selector: (Optional) Limit the returned fields. Valid values: "all", "status" (default).

        :returns: Event (fields limited based on selector).
        """
        # Selector of fields
        if selector not in ["all", "status"]:
            raise ValueError(
                f'invalid selector: {selector} (must be either "all" or "status")'
            )

        # Issue request and return response
        return self.http.get(
            path=f"/pipelines/{quote(pipeline_name, safe='')}/events/{quote(event_id, safe='')}?selector={selector}"
        )
