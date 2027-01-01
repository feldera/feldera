"""
DuckDB client that executes queries inside a Docker sidecar container.

The DuckDB sidecar shares a Docker volume with the Feldera pipeline-manager,
so it can read Delta Lake tables written by Feldera.
"""

import json
import logging
import subprocess
from pathlib import Path
from typing import Any

from docker_manager import PROJECT_NAME, Service
from wait import WAIT_LIMIT_S, wait_for_condition

logger = logging.getLogger(__name__)

DELTA_ROOT = "/data/delta"
COMPOSE_FILE = str(Path(__file__).parent / "docker-compose.yml")


class DockerDuckDB:
    """
    Execute DuckDB SQL inside a Docker Compose sidecar container.

    Each call to :meth:`sql` runs ``docker compose exec duckdb duckdb -json``
    and returns the parsed JSON result rows.

    :param compose_file: Path to the docker-compose.yml file.
    :param project_name: Docker Compose project name.
    :param service: Name of the DuckDB service in docker-compose.yml.
    """

    def __init__(
        self,
        compose_file: str = COMPOSE_FILE,
        project_name: str = PROJECT_NAME,
        service: str = Service.DUCKDB,
    ) -> None:
        self._compose_file = compose_file
        self._project_name = project_name
        self._service = service

    def sql(self, query: str) -> list[dict[str, Any]]:
        """
        Execute a SQL query via the DuckDB sidecar and return result rows.

        The ``delta`` extension is pre-installed at container startup and
        auto-loaded by DuckDB when ``delta_scan()`` is used.

        :param query: The SQL query to execute.
        :return: A list of row dicts (column name → value).
        :raises RuntimeError: If the command fails.
        """
        cmd = [
            "docker",
            "compose",
            "-f",
            self._compose_file,
            "-p",
            self._project_name,
            "exec",
            "-T",
            self._service,
            "/duckdb",
            "-json",
            "-c",
            query,
        ]

        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=WAIT_LIMIT_S,
        )

        if result.returncode != 0:
            raise RuntimeError(
                f"DuckDB query failed (exit {result.returncode}):\nSQL: {query}\nstderr: {result.stderr[:1000]}"
            )

        output = result.stdout.strip()
        if not output or output == "[]":
            return []

        try:
            return json.loads(output)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Failed to parse DuckDB JSON output: {exc}\nraw output: {output[:500]}") from exc

    def delta_path(self, table_name: str) -> str:
        """Return the in-container path for a Delta table."""
        return f"{DELTA_ROOT}/{table_name}"

    def get_net_count(self, table_name: str) -> int:
        """
        Return the net row count (inserts minus deletes) for a Delta table.

        Uses DuckDB's ``delta_scan()`` which reads the **data** from the latest
        transaction log version.

        The ``__feldera_op`` column is a **data column** that Feldera writes in
        every row (``'i'`` for insert, ``'d'`` for delete).

        :param table_name: The Delta table subdirectory name.
        :return: Net row count.
        """
        path = self.delta_path(table_name)
        rows = self.sql(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE __feldera_op = 'i') AS inserts,
                COUNT(*) FILTER (WHERE __feldera_op = 'd') AS deletes
            FROM delta_scan('{path}')
            """
        )
        if not rows:
            return 0
        return int(rows[0]["inserts"]) - int(rows[0]["deletes"])

    def get_delta_version(self, table_name: str) -> int:
        """
        Return the current version of a Delta table by counting log entries.

        :param table_name: The Delta table subdirectory name.
        :return: The current Delta table version (0-based), or -1 if empty.
        """
        path = self.delta_path(table_name)
        rows = self.sql(f"SELECT count(*) AS n FROM glob('{path}/_delta_log/*.json')")
        if not rows or int(rows[0]["n"]) == 0:
            return -1
        return int(rows[0]["n"]) - 1

    def list_parquet_files(self, table_name: str) -> set[str]:
        """
        Return the set of Parquet file names in a Delta table directory.

        :param table_name: The Delta table subdirectory name.
        :return: Set of file name strings.
        """
        path = self.delta_path(table_name)
        rows = self.sql(f"SELECT replace(file, '{path}/', '') AS name FROM glob('{path}/*.parquet') AS t(file)")
        return {r["name"] for r in rows}

    def wait_for_net_count(self, table_name: str, expected_count: int) -> None:
        """
        Wait until the net count of a Delta table is *expected_count*. The table can
        have fewer rows, or not exist, until Feldera has written its last commit.

        :param table_name: The Delta table subdirectory name.
        :param expected_count: The exact net row count to wait for.
        :raises TimeoutError: If the count is not reached in time.
        """
        last_seen: int | str = "never read"

        def has_expected_count() -> bool:
            nonlocal last_seen
            try:
                last_seen = self.get_net_count(table_name)
            except RuntimeError as exc:
                last_seen = str(exc)
            return last_seen == expected_count

        try:
            wait_for_condition(f"Delta '{table_name}' has {expected_count} net rows", has_expected_count)
        except TimeoutError as exc:
            raise TimeoutError(f"{exc} (last: {last_seen})") from None
