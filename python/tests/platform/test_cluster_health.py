from http import HTTPStatus

from tests.wait import wait_for_condition

from .helper import get, API_PREFIX


def test_cluster_health_check():
    """
    Poll the cluster health endpoint until both runner and compiler are healthy.

    - Repeatedly query the cluster health endpoint.
    - If both runner and compiler report healthy=true, expect HTTP 200 and stop.
    - Otherwise expect HTTP 503 while waiting.
    """
    # Endpoint used by the Rust test client (mirrored here).
    endpoint = f"{API_PREFIX}/cluster_healthz"

    def is_healthy() -> bool:
        resp = get(endpoint)
        status_code = resp.status_code

        try:
            body = resp.json()
        except Exception:
            raise AssertionError(
                f"Invalid JSON response from cluster health endpoint: status={status_code}, body={resp.text!r}"
            )

        if body.get("all_healthy") is True:
            # Both components healthy; must be HTTP 200.
            assert status_code == HTTPStatus.OK, (
                f"Expected 200 when both runner and compiler are healthy; got {status_code}, body={body}"
            )
            return True
        # While either component unhealthy, the API should signal service unavailable.
        assert status_code == HTTPStatus.SERVICE_UNAVAILABLE, (
            f"Expected 503 while unhealthy; got {status_code}, body={body}"
        )
        return False

    wait_for_condition("runner and compiler are healthy", is_healthy)


def test_health_check():
    """
    Poll the /healthz endpoint until it reports overall healthy or timeouts.

    Success condition:
      status code 200 and body == {"status": "healthy"}

    Acceptable transient condition (database not ready yet):
      status code 500 and body == {
        "status": "unhealthy: unable to reach database (see logs for further details)"
      }
    """
    endpoint = "/healthz"  # Not versioned in the Rust tests.

    def is_healthy() -> bool:
        resp = get(endpoint)
        status = resp.status_code
        try:
            body = resp.json()
        except Exception:
            raise AssertionError(
                f"Invalid JSON from health endpoint: status={status}, body={resp.text!r}"
            )

        if status == HTTPStatus.OK and body == {"status": "healthy"}:
            return True
        assert status == HTTPStatus.INTERNAL_SERVER_ERROR and body == {
            "status": "unhealthy: unable to reach database (see logs for further details)"
        }, f"Unexpected health check response: status={status}, body={body}"
        return False

    wait_for_condition("the manager is healthy", is_healthy)
