"""
Helper utilities for platform tests.

Provides:

- Lightweight REST wrappers (no SDK abstraction where raw status codes matter)
- Polling helpers (compilation, generic condition)
- Simple selector/object helpers

No automatic cleanup; pipelines are left in place for inspection after failures.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
import unittest
from http import HTTPStatus
from typing import Any, Dict, Iterable
from urllib.parse import quote, quote_plus

import pytest
import requests
from feldera.testutils import (
    FELDERA_TEST_NUM_HOSTS,
    FELDERA_TEST_NUM_WORKERS,
    feldera_bearer_token,
    reclaim_pipeline,
)

from tests import (
    BASE_URL,
    FELDERA_REQUESTS_VERIFY,
    TEST_CLIENT,
    unique_pipeline_name,
)
from tests.utils import runs_on_gen2, wait_for_condition, wait_for_records

API_PREFIX = "/v0"

# A storage class the installation has. Unset: tests that need one skip that part.
STORAGE_CLASS = os.environ.get("FELDERA_TEST_STORAGE_CLASS")
# A volume attributes class the installation has. Unset: tests that need one skip.
VOLUME_ATTRIBUTES_CLASS = os.environ.get("FELDERA_TEST_VOLUME_ATTRIBUTES_CLASS")

# Pipeline create (POST /pipelines) and replace or update (PUT/PATCH /pipelines/<name>).
_PIPELINE_WRITE_PATH = re.compile(rf"^{API_PREFIX}/pipelines(/[^/?]+)?/?(\?.*)?$")

# The 503 error codes that `http_request` retries, and for how long. With each
# of them the manager did not apply the request: it could not connect to the
# pipeline, or it could not get the keys that verify the bearer token.
NOT_APPLIED_ERROR_CODES = frozenset(
    {"PipelineInteractionConnectFailed", "AuthProviderUnavailable"}
)
NOT_APPLIED_RETRY_S = 30.0

logger = logging.getLogger(__name__)


def _base_headers() -> Dict[str, str]:
    headers = {
        "Accept": "application/json",
    }

    # Resolved per request: a GitHub Actions ID token expires mid-suite.
    token = feldera_bearer_token()
    if token:
        headers["Authorization"] = f"Bearer {token}"

    return headers


def api_url(fragment: str) -> str:
    if not fragment.startswith("/"):
        fragment = "/" + fragment
    return f"{API_PREFIX}{fragment}"


def _with_pinned_runtime_version(method: str, path: str, body: Any) -> Any:
    """
    Mirror `PipelineBuilder`: when `FELDERA_RUNTIME_VERSION` is set, a pipeline
    write that names no runtime version gets it, so raw REST tests run on the
    same engine as the SDK tests.
    """
    runtime_version = os.environ.get("FELDERA_RUNTIME_VERSION")
    if not runtime_version or not isinstance(body, dict):
        return body
    if method.upper() not in ("POST", "PUT", "PATCH"):
        return body
    if not _PIPELINE_WRITE_PATH.match(path):
        return body
    # A PATCH without program_config leaves the stored one untouched.
    if method.upper() == "PATCH" and "program_config" not in body:
        return body
    program_config = body.get("program_config", {})
    if not isinstance(program_config, dict) or "runtime_version" in program_config:
        return body
    return {
        **body,
        "program_config": {**program_config, "runtime_version": runtime_version},
    }


def http_request(method: str, path: str, **kwargs) -> requests.Response:
    """
    Low-level request wrapper. Raises only on network errors.

    The only retry is on a 503 with one of `NOT_APPLIED_ERROR_CODES`, for up
    to `NOT_APPLIED_RETRY_S`. The manager did not apply the request, so
    resending it is safe, even for ingress. Any other response, including
    other 503s, is returned as is.

    Args:
        method: HTTP method (GET, POST, etc.)
        path: URL path
        base_headers: Optional override for base headers. If None (default), uses _base_headers().
                      If empty dict {}, no base headers are applied (for testing unauthenticated requests).
        **kwargs: Additional arguments passed to requests.request()
    """
    if not path.startswith("/"):
        path = "/" + path
    url = BASE_URL.rstrip("/") + path
    if "json" in kwargs:
        kwargs["json"] = _with_pinned_runtime_version(method, path, kwargs["json"])

    # Allow override of base headers for testing unauthenticated requests
    base_headers_arg = kwargs.pop("base_headers", None)
    if base_headers_arg is None:
        base_headers = _base_headers()  # Default: include auth headers
    else:
        base_headers = base_headers_arg  # Override: could be {} for no auth

    custom_headers = kwargs.pop("headers", None) or {}
    headers = {
        **base_headers,
        **custom_headers,
    }  # Merge, with custom headers taking precedence

    # Provide a default timeout to avoid hanging tests.
    timeout = kwargs.pop("timeout", 30)
    kwargs["verify"] = FELDERA_REQUESTS_VERIFY
    deadline = time.monotonic() + NOT_APPLIED_RETRY_S
    while True:
        resp = requests.request(
            method.upper(), url, headers=headers, timeout=timeout, **kwargs
        )
        if not _is_not_applied(resp) or time.monotonic() >= deadline:
            return resp
        logger.warning("%s %s: %s; retrying", method.upper(), path, resp.text)
        resp.close()
        time.sleep(0.5)


def _is_not_applied(resp: requests.Response) -> bool:
    """True if the manager answered 503 with one of `NOT_APPLIED_ERROR_CODES`."""
    if resp.status_code != HTTPStatus.SERVICE_UNAVAILABLE:
        return False
    try:
        body = resp.json()
    except ValueError:
        return False
    return isinstance(body, dict) and body.get("error_code") in NOT_APPLIED_ERROR_CODES


def get(path: str, **kw) -> requests.Response:
    return http_request("GET", path, **kw)


def get_pipeline(name: str, selector: str) -> requests.Response:
    return get(f"{API_PREFIX}/pipelines/{name}?selector={selector}")


def post_no_body(path: str, **kw):
    return http_request("POST", path, **kw)


def post_json(path: str, body: Dict[str, Any], **kw) -> requests.Response:
    return http_request("POST", path, json=body, **kw)


def put_json(path: str, body: Dict[str, Any], **kw) -> requests.Response:
    return http_request("PUT", path, json=body, **kw)


def patch_json(path: str, body: Dict[str, Any], **kw) -> requests.Response:
    return http_request("PATCH", path, json=body, **kw)


def delete(path: str, **kw) -> requests.Response:
    return http_request("DELETE", path, **kw)


def create_pipeline(name: str, sql: str):
    payload: Dict[str, Any] = {
        "name": name,
        "program_code": sql,
        "runtime_config": {
            "workers": FELDERA_TEST_NUM_WORKERS,
            "hosts": FELDERA_TEST_NUM_HOSTS,
            "logging": "debug",
        },
    }
    r = post_json(api_url("/pipelines"), payload)
    assert r.status_code == HTTPStatus.CREATED, r.text
    wait_for_program_success(name, 1)


def start_pipeline(name: str, wait: bool = True):
    TEST_CLIENT.start_pipeline(name, wait=wait)


def resume_pipeline(name: str, wait: bool = True):
    TEST_CLIENT.resume_pipeline(name, wait=wait)


def start_pipeline_as_paused(name: str, wait: bool = True):
    TEST_CLIENT.start_pipeline_as_paused(name, wait=wait)


def pause_pipeline(name: str, wait: bool = True):
    TEST_CLIENT.pause_pipeline(name, wait=wait)


def stop_pipeline(
    name: str, force: bool = True, wait: bool = True, timeout_s: float | None = None
):
    TEST_CLIENT.stop_pipeline(name, force=force, wait=wait, timeout_s=timeout_s)


def clear_pipeline(name: str, wait: bool = True, timeout_s: float | None = None):
    r = post_no_body(f"{API_PREFIX}/pipelines/{name}/clear")
    if wait and r.status_code == HTTPStatus.ACCEPTED:
        TEST_CLIENT.clear_storage(name, timeout_s=timeout_s)
    return r


def reset_pipeline(name: str):
    """Force-stop `name` and clear its storage."""
    if get_pipeline(name, "status").status_code != HTTPStatus.OK:
        return
    for failure in reclaim_pipeline(name):
        logger.warning("pipeline cleanup: %s", failure)


def delete_pipeline(name: str):
    return delete(api_url(f"pipelines/{name}"))


def cleanup_pipeline(name: str):
    reset_pipeline(name)
    delete_pipeline(name)


def connector_action(pipeline: str, table: str, connector: str, action: str):
    table_enc = quote(table, safe="")
    r = post_no_body(
        api_url(
            f"/pipelines/{pipeline}/tables/{table_enc}/connectors/{connector}/{action}"
        )
    )
    return r


def output_connector_action(pipeline: str, view: str, connector: str, action: str):
    view_enc = quote(view, safe="")
    r = post_no_body(
        api_url(
            f"/pipelines/{pipeline}/views/{view_enc}/connectors/{connector}/{action}"
        )
    )
    return r


def adhoc_query_json(pipeline: str, sql: str):
    "Runs a SQL query, returns results as list of dicts (JSON lines format)."
    path = api_url(f"/pipelines/{pipeline}/query?sql={quote_plus(sql)}&format=json")
    resp = get(path)
    assert resp.status_code == HTTPStatus.OK, (
        f"Adhoc query failed: status={resp.status_code}, body={resp.text}"
    )
    raw = resp.text.strip()
    if not raw:
        return []
    lines = raw.split("\n")
    return [json.loads(line) for line in lines if line]


def pipeline_stats(pipeline: str):
    r = get(api_url(f"/pipelines/{pipeline}/stats"))
    assert r.status_code == HTTPStatus.OK, (r.status_code, r.text)
    return r.json()


def wait_for_pipeline_reachable(pipeline_name: str, timeout_s: float = 30.0) -> None:
    """
    Poll the pipeline's `/stats` endpoint until it responds.

    `start_pipeline()`/`resume_pipeline()`/`start_pipeline_as_paused()` (`wait=True`)
    only wait for the control plane's deployment_status to report "running";
    the pod itself can still be briefly unreachable through its k8s service
    afterward. Call this before the *first* raw helper call that talks to the
    pod directly -- ingress, egress, stats, metrics, logs, checkpoint, clear,
    circuit profiles, etc. -- to absorb that startup race instead of flaking
    on it. Raw helpers retry only `PipelineInteractionConnectFailed`; this
    also waits out `PipelineInteractionUnreachable`.

    Calls made through the `feldera.Pipeline`/`FelderaClient` SDK (e.g.
    `pipeline.input_json`, `pipeline.query`) don't need this call: they
    already retry transient 503s themselves.

    A successful call does not prove that later calls will reach the pod: a
    connection attempt to a healthy pod can still time out. Raw helpers retry
    that case themselves, so no further wait is needed.

    :raises RuntimeError: If an error other than transient unreachability is
        returned.
    :raises TimeoutError: If the pod is still unreachable after `timeout_s`.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        response = get(api_url(f"/pipelines/{pipeline_name}/stats"))
        if response.status_code == HTTPStatus.OK:
            return
        if (
            response.status_code == HTTPStatus.SERVICE_UNAVAILABLE
            and response.json().get("error_code")
            in ("PipelineInteractionUnreachable", "PipelineInteractionConnectFailed")
        ):
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"pipeline '{pipeline_name}' still unreachable after {timeout_s:.0f}s"
                )
            time.sleep(0.5)
            continue
        raise RuntimeError(
            f"unexpected response waiting for pipeline '{pipeline_name}' to "
            f"become reachable: {response.status_code} {response.text}"
        )


def connector_stats(pipeline: str, table: str, connector: str):
    table_enc = quote(table, safe="")
    res = get(
        api_url(
            f"/pipelines/{pipeline}/tables/{table_enc}/connectors/{connector}/stats"
        )
    )
    assert res.status_code == HTTPStatus.OK, (res.status_code, res.text)
    return res.json()


def connector_paused(pipeline, table: str, connector: str) -> bool:
    return connector_stats(pipeline, table, connector)["paused"]


def output_connector_stats(pipeline: str, view: str, connector: str):
    view_enc = quote(view, safe="")
    res = get(
        api_url(f"/pipelines/{pipeline}/views/{view_enc}/connectors/{connector}/stats")
    )
    assert res.status_code == HTTPStatus.OK, (res.status_code, res.text)
    return res.json()


def output_connector_paused(pipeline: str, view: str, connector: str) -> bool:
    return output_connector_stats(pipeline, view, connector)["paused"]


def wait_for_program_success(
    pipeline_name: str,
    expected_program_version: int,
    timeout_s: float = 1800.0,
    poll_interval_s: float = 0.5,
) -> None:
    """
    Wait until the pipeline's program has compiled successfully and reached
    `expected_program_version`.
    """
    TEST_CLIENT._wait_for_compilation(
        pipeline_name,
        expected_program_version=expected_program_version,
        timeout_s=timeout_s,
        poll_interval_s=poll_interval_s,
    )


def compilation_refreshes() -> int:
    """
    By how much the compilation of a program without UDFs increases the
    `refresh_version` of its pipeline: by one when it reaches `SqlCompiled`,
    which Gen-2 skips, and by one when it reaches `Success`.
    """
    return 1 if runs_on_gen2() else 2


def wait_until_compiled(pipeline, timeout_s: float = 600.0) -> None:
    """
    Wait until the latest program of `pipeline` compiles.

    Call this after a program change and before `start(timeout_s=...)`.
    Then the start timeout does not include time in the compiler queue.
    """
    # A program change sets the new version and `Pending` in one step,
    # so this never accepts the old program as compiled.
    wait_for_program_success(pipeline.name, pipeline.program_version(), timeout_s)


def extract_object_by_name(
    collection: Iterable[Dict[str, Any]], name: str
) -> Dict[str, Any]:
    for obj in collection:
        if obj.get("name") == name:
            return obj
    raise KeyError(f"Object with name '{name}' not found in collection")


def gen_pipeline_name(func):
    """
    Decorator for pytest functions that automatically generates a unique pipeline name.
    The decorated function will receive a 'pipeline_name' parameter.

    After the test completes, attempts to delete the pipeline but ignores any errors.
    """
    return pytest.mark.usefixtures("pipeline_name")(func)


class PipelineTestCase(unittest.TestCase):
    """Base class for unittest tests that own pipelines on a shared instance.

    Subclasses call ``self.register_for_cleanup(base)`` to get a unique
    pipeline name. Each call cleans any leftover named pipeline and
    registers an ``addCleanup`` that stops the pipeline and clears its
    storage when the test finishes, regardless of pass or fail.

    This mirrors the ``pipeline_name`` pytest fixture in ``conftest.py``
    for code that still uses ``unittest.TestCase``.
    """

    def register_for_cleanup(self, base: str) -> str:
        name = unique_pipeline_name(base)
        cleanup_pipeline(name)
        self.addCleanup(reset_pipeline, name)
        return name


__all__ = [
    "API_PREFIX",
    "HTTPStatus",
    "http_request",
    "get",
    "post_json",
    "put_json",
    "patch_json",
    "delete",
    "wait_for_program_success",
    "wait_for_condition",
    "wait_for_records",
    "unique_pipeline_name",
    "extract_object_by_name",
    "gen_pipeline_name",
    "connector_action",
    "PipelineTestCase",
]
