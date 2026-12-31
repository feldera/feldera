import logging
import pathlib
import time
import warnings
from collections import deque
from datetime import datetime
from threading import Event
from typing import (
    Any,
    Callable,
    Dict,
    Generator,
    List,
    Mapping,
    Optional,
)
from uuid import UUID

import pandas
import pyarrow as pa

from feldera._callback_runner import CallbackRunner
from feldera._helpers import chunk_dataframe, ensure_dataframe_has_columns
from feldera._long_operation_warning import LongOperationWarning
from feldera.enums import (
    BootstrapPolicy,
    CheckpointStatus,
    CompletionTokenStatus,
    DeploymentDesiredStatus,
    DeploymentResourcesDesiredStatus,
    DeploymentResourcesStatus,
    DeploymentRuntimeDesiredStatus,
    DeploymentRuntimeStatus,
    PipelineFieldSelector,
    PipelineStatus,
    ProgramStatus,
    StorageStatus,
    TransactionStatus,
)
from feldera.output_handler import OutputHandler
from feldera.rest.errors import (
    FelderaAPIError,
    FelderaCommunicationError,
    FelderaTimeoutError,
)
from feldera.rest.feldera_client import FelderaClient
from feldera.rest.logs import LogStream
from feldera.rest.pipeline import Pipeline as InnerPipeline
from feldera.rest.sql_table import SQLTable
from feldera.rest.sql_view import SQLView
from feldera.runtime_config import RuntimeConfig
from feldera.stats import InputEndpointStatus, OutputEndpointStatus, PipelineStatistics
from feldera.types import CheckpointMetadata

logger = logging.getLogger(__name__)


class Pipeline:
    def __init__(self, client: FelderaClient):
        self.client: FelderaClient = client
        self._inner: InnerPipeline | None = None

    @staticmethod
    def _from_inner(inner: InnerPipeline, client: FelderaClient) -> "Pipeline":
        pipeline = Pipeline(client)
        pipeline._inner = inner
        return pipeline

    def refresh(self, field_selector: PipelineFieldSelector):
        """
        Calls the backend to get the updated, latest version of the pipeline.

        :param field_selector: Choose what pipeline information to refresh; see PipelineFieldSelector enum definition.

        :raises FelderaConnectionError: If there is an issue connecting to the backend.
        """

        self._inner = self.client.get_pipeline(self.name, field_selector)

    def status(self) -> PipelineStatus:
        """
        Return the current status of the pipeline.
        """

        try:
            self.refresh(PipelineFieldSelector.STATUS)
            return PipelineStatus.from_str(self._inner.deployment_status)

        except FelderaAPIError as err:
            if err.status_code == 404:
                return PipelineStatus.NOT_FOUND
            else:
                raise err

    def wait_for_status(
        self, expected_status: PipelineStatus, timeout: Optional[int] = None
    ) -> None:
        """
        Wait for the pipeline to reach the specified status.

        :param expected_status: The status to wait for
        :param timeout: Maximum time to wait in seconds. If None, waits forever (default: None)
        :raises TimeoutError: If the expected status is not reached within the timeout
        """
        start_time = time.monotonic()
        while True:
            current_status = self.status()
            if current_status == expected_status:
                return

            if timeout is not None and time.monotonic() - start_time >= timeout:
                raise TimeoutError(
                    f"Pipeline did not reach {expected_status.name} status within {timeout} seconds"
                )

            time.sleep(1)

    def wait_for_condition(
        self,
        description: str,
        predicate_func: Callable[["Pipeline"], bool],
        timeout_s: float | None = None,
        poll_interval_s: float = 0.1,
    ) -> None:
        """
        Wait until `predicate_func(self)` returns true.

        :param description: Description of the condition for the timeout error.
        :param predicate_func: Function that checks the condition on this pipeline.
        :param timeout_s: Maximum wait in seconds. None means wait indefinitely.
        :param poll_interval_s: Time in seconds between checks. The timeout is
            checked between calls to the predicate at this interval.
        :raises TimeoutError: If the condition is not met within the timeout.
        :raises ValueError: If the poll interval exceeds the timeout.
        """
        if timeout_s is not None and poll_interval_s > timeout_s:
            raise ValueError(
                f"poll interval ({poll_interval_s}s) cannot be larger than"
                f" timeout ({timeout_s}s)"
            )

        start = time.monotonic()
        while not predicate_func(self):
            time.sleep(poll_interval_s)
            if timeout_s is not None and time.monotonic() - start >= timeout_s:
                raise TimeoutError(
                    f"timeout ({timeout_s}s) waiting for condition '{description}'"
                )

    def stats(self) -> PipelineStatistics:
        """Gets the pipeline metrics and performance counters."""

        return PipelineStatistics.from_dict(self.client.get_pipeline_stats(self.name))

    def deployment(self) -> dict:
        """Gets the desired and current CPU, memory, and storage of each host."""

        return self.client.get_pipeline_deployment(self.name)

    def metrics(self, format: str = "prometheus"):
        """Gets the pipeline circuit metrics.

        :param format: The metrics format, "prometheus" (default) or "json".
        :return: Prometheus exposition text as `str`, or a `dict` for "json".
        """

        return self.client.get_pipeline_metrics(self.name, format=format)

    def logs(self, follow: bool = True) -> Generator[str, None, None]:
        """Gets the pipeline logs.

        :param follow: Set False to stop after the retained logs instead of
            waiting for new lines.
        """

        return self.client.get_pipeline_logs(self.name, follow=follow)

    def resume_logs(self, cursor: Optional[str] = None) -> LogStream:
        """
        Open the pipeline logs stream, starting from the last read line (cursor).

        Where :meth:`logs` replays the whole retained buffer on every connection, this
        delivers only the lines following `cursor`.

        The logs buffer is discarded when the runner restarts or the pipeline is deleted,
        and survives a pipeline being stopped and started. A cursor issued during an
        earlier lifetime of the buffer is not an error: the stream starts at the beginning
        of the retained buffer, and `LogPosition.gap` names the lines that were lost.

        For example, to keep reading the logs across dropped connections::

            cursor = None
            while True:
                with pipeline.resume_logs(cursor) as stream:
                    for line in stream:
                        print(line)
                    cursor = stream.cursor()

        :param cursor: The position to resume after, as returned by
            :meth:`feldera.rest.logs.LogStream.cursor`. `None` starts at the beginning of
            the retained buffer.
        :return: The open stream. Close it when done reading.
        """

        return self.client.resume_pipeline_logs(self.name, cursor)

    def input_pandas(
        self,
        table_name: str,
        df: pandas.DataFrame,
        force: bool = False,
        connector_metadata: Optional[Mapping[str, Any]] = None,
    ) -> Optional[str]:
        """
        Push all rows in a pandas DataFrame to the pipeline.

        The pipeline must either be in RUNNING or PAUSED states to push data.
        An error will be raised if the pipeline is in any other state.

        The dataframe must have the same columns as the table in the pipeline.

        :param table_name: The name of the table to insert data into.
        :param df: The pandas DataFrame to be pushed to the pipeline.
        :param force: `True` to push data even if the pipeline is paused. `False` by default.
        :param connector_metadata: Connector metadata for every row of the DataFrame,
            as a dict of attribute names to values. ``CONNECTOR_METADATA()`` returns it
            for the rows. None by default.

        :returns: The completion token of the last chunk pushed, which also covers
            the earlier chunks, or None if the DataFrame is empty and nothing was pushed.

        :raises ValueError: If the table does not exist in the pipeline.
        :raises RuntimeError: If the pipeline is not in a valid state to push data.
        :raises RuntimeError: If the pipeline is paused and force is not set to `True`.
        """

        status = self.status()
        if status not in [
            PipelineStatus.RUNNING,
            PipelineStatus.PAUSED,
            PipelineStatus.CONCURRENTBOOTSTRAPPING,
            PipelineStatus.SYNCHRONIZING,
        ]:
            raise RuntimeError("Pipeline must be running or paused to push data")

        if not force and status == PipelineStatus.PAUSED:
            raise RuntimeError("Pipeline is paused, set force=True to push data")

        ensure_dataframe_has_columns(df)

        pipeline = self.client.get_pipeline(self.name, PipelineFieldSelector.ALL)
        if table_name.lower() != "now" and table_name.lower() not in [
            tbl.name.lower() for tbl in pipeline.tables
        ]:
            raise ValueError(
                f"Cannot push to table '{table_name}': table with this name"
                f" does not exist in the '{self.name}' pipeline"
            )
        else:
            # consider validating the schema here
            token = None
            for datum in chunk_dataframe(df):
                token = self.client.push_to_pipeline(
                    self.name,
                    table_name,
                    "json",
                    datum.to_json(orient="records", date_format="epoch"),
                    json_flavor="pandas",
                    array=True,
                    serialize=False,
                    force=force,
                    connector_metadata=connector_metadata,
                )
            return token

    def input_json(
        self,
        table_name: str,
        data: Dict | list,
        update_format: str = "raw",
        force: bool = False,
        wait: bool = True,
        connector_metadata: Optional[Mapping[str, Any]] = None,
        **kwargs,
    ) -> str:
        """
        Push this JSON data to the specified table of the pipeline.

        The pipeline must either be in RUNNING or PAUSED states to push data.
        An error will be raised if the pipeline is in any other state.

        :param table_name: The name of the table to push data into.
        :param data: The JSON encoded data to be pushed to the pipeline. The data should be in the form:
            `{'col1': 'val1', 'col2': 'val2'}` or `[{'col1': 'val1', 'col2': 'val2'}, {'col1': 'val1', 'col2': 'val2'}]`
        :param update_format: The update format of the JSON data to be pushed to the pipeline. Must be one of:
            "raw", "insert_delete". https://docs.feldera.com/formats/json#the-insertdelete-format
        :param force: `True` to push data even if the pipeline is paused. `False` by default.
        :param wait: If True, blocks until this input has been processed by the pipeline
        :param connector_metadata: Connector metadata for every record of this request,
            as a dict of attribute names to values. ``CONNECTOR_METADATA()`` returns it
            for the records, so a column declared with
            ``DEFAULT CAST(CONNECTOR_METADATA()['name'] AS type)`` takes its value from
            the ``name`` attribute. None by default.
        :param kwargs: Additional key word arguments forwarded to the Client push_to_pipeline method

        :returns: The completion token to this input.

        :raises ValueError: If the update format is invalid.
        :raises FelderaAPIError: If the pipeline is not in a valid state to push data.
        :raises RuntimeError: If the pipeline is paused and `force` is not set to `True`.
        """

        status = self.status()
        if not force and status == PipelineStatus.PAUSED:
            raise RuntimeError("Pipeline is paused, set force=True to push data")

        if update_format not in ["raw", "insert_delete"]:
            raise ValueError("update_format must be one of raw or insert_delete")

        array = True if isinstance(data, list) else False
        return self.client.push_to_pipeline(
            self.name,
            table_name,
            "json",
            data,
            update_format=update_format,
            array=array,
            force=force,
            wait=wait,
            connector_metadata=connector_metadata,
            **kwargs,
        )

    def pause_input_connector(self, table_name: str, connector_name: str):
        """
        Pause the specified input connector.

        A paused input connector stops fetching data from its source. All
        connectors are RUNNING by default.

        Refer to the connector documentation for more information:
            https://docs.feldera.com/connectors/orchestration#input-connectors

        :param table_name: The name of the table that the connector is attached to.
        :param connector_name: The name of the connector to pause.

        :raises FelderaAPIError: If the connector is not found, or if the pipeline is not running.
        """

        self.client.pause_input_connector(self.name, table_name, connector_name)

    def start_input_connector(self, table_name: str, connector_name: str):
        """
        Start (resume) the specified input connector.

        Refer to the connector documentation for more information:
            https://docs.feldera.com/connectors/orchestration#input-connectors

        :param table_name: The name of the table that the connector is attached to.
        :param connector_name: The name of the connector to start.

        :raises FelderaAPIError: If the connector is not found, or if the pipeline is not running.
        """

        self.client.start_input_connector(self.name, table_name, connector_name)

    def input_connector_command(
        self,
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
        ``{"set_target_version": 7}``; :meth:`set_delta_target_version` sends
        that command.

        :param table_name: The name of the table that the connector is attached to.
        :param connector_name: The name of the connector.
        :param command: The command.
        :param idempotent: True if the command is safe to repeat. The client
            then sends the command again after a failure that leaves its
            outcome unknown, such as a dropped connection or a 503 response.
            Otherwise the client raises the error of such a failure.
        :return: The result of the command, as the connector defines it.

        :raises FelderaAPIError: If the connector is not found, if the
            pipeline is not running, or if the connector does not support the
            command or cannot execute it in its current state.
        """

        return self.client.input_connector_command(
            self.name, table_name, connector_name, command, idempotent=idempotent
        )

    def set_delta_target_version(
        self, table_name: str, connector_name: str, target_version: int
    ) -> bool:
        """
        Set the table version that a Delta Lake input connector ingests up to.

        The connector must have ``transaction_mode`` set to ``manual``. It
        ingests its table up to and including ``target_version`` in one
        transaction: the transaction that :meth:`start_transaction` started,
        if one is open, or else a transaction of its own.

        The function returns when the connector is in that transaction. It
        does not wait until the connector has ingested the table. To ingest
        several tables in one transaction and wait for it to commit, use
        :meth:`advance_delta_tables`.

        The function is safe to repeat with the same target version, and the
        client repeats the command after a failure that leaves its outcome
        unknown. After such a repeat, the function can return False for a
        target version that the first attempt set, if the connector has
        ingested the table up to it meanwhile.

        :param table_name: The name of the table that the connector is attached to.
        :param connector_name: The name of the connector.
        :param target_version: The table version to ingest up to.
        :return: True if the connector is in a transaction in which it ingests
            the table up to ``target_version``. False if the connector was at
            that version already, so that it ingests nothing.

        :raises FelderaAPIError: If the connector refuses the target version.
            The status code is 400 if the table has no such version or the
            version is lower than the one that the connector has ingested,
            and 409 if the connector is paused or the transaction that holds
            its previous target version has not committed.
        """

        result = self.input_connector_command(
            table_name,
            connector_name,
            {"set_target_version": target_version},
            idempotent=True,
        )
        return result["status"] == "accepted"

    def advance_delta_tables(
        self,
        target_versions: Mapping[tuple[str, str], int],
        timeout_s: Optional[float] = None,
    ):
        """
        Ingest several Delta tables up to the given versions in one transaction.

        The function starts a transaction, sets the target version of each
        connector with :meth:`set_delta_target_version`, commits the
        transaction, and returns when it has committed. The views of the
        pipeline thus change from the old versions of all the tables to the
        new versions in one step.

        Each connector must have ``transaction_mode`` set to ``manual``. A
        connector that is at its target version already ingests nothing, so
        the function is safe to repeat with the same target versions.

        A transaction cannot be rolled back. If a connector refuses its
        target version, the function sets no other target version, commits
        the transaction with the target versions that the connectors before
        it accepted, and raises the error of the refusal.

        In a multihost pipeline, a distributed connector can refuse its first
        target version on one host after another host has accepted it. The
        transaction then cannot commit until the command reaches every host,
        so pass ``timeout_s`` to limit the wait, and send the command again
        with :meth:`set_delta_target_version`.

        :param target_versions: The table version to ingest up to for each
            connector, as ``{(table_name, connector_name): target_version}``.
        :param timeout_s: Maximum time (in seconds) to wait for the
            transaction to commit. If None, the function waits indefinitely.

        :raises FelderaAPIError: If the pipeline cannot start the transaction,
            for example because the API has a transaction open, or if a
            connector refuses its target version.
        :raises TimeoutError: If the transaction does not commit within
            ``timeout_s``.
        :raises RuntimeError: If a connector stopped with a fatal error. The
            transaction has then committed, and a part of the changes of that
            table can be missing from it.
        """

        if not target_versions:
            return

        transaction = self.start_transaction_response()
        try:
            for (table_name, connector_name), target_version in target_versions.items():
                self.set_delta_target_version(
                    table_name, connector_name, target_version
                )
        finally:
            # A transaction cannot be rolled back, and an open transaction
            # holds back the outputs of the pipeline, so commit it also after
            # an error.
            self.commit_transaction(
                transaction["transaction_id"],
                timeout_s=timeout_s,
                incarnation_uuid=transaction["incarnation_uuid"],
            )

        stopped = []
        for table_name, connector_name in target_versions:
            fatal_error = self.input_connector_stats(
                table_name, connector_name
            ).fatal_error
            if fatal_error is not None:
                stopped.append(f"{table_name}.{connector_name}: {fatal_error}")
        if stopped:
            raise RuntimeError(
                "the transaction committed, but these connectors stopped with a "
                "fatal error, so a part of their input can be missing: "
                + "; ".join(stopped)
            )

    def pause_connector(self, table_name: str, connector_name: str):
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
        self.pause_input_connector(table_name, connector_name)

    def resume_connector(self, table_name: str, connector_name: str):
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
        self.start_input_connector(table_name, connector_name)

    def pause_output_connector(self, view_name: str, connector_name: str):
        """
        Pause the specified output connector.

        A paused output connector discards the output it receives instead of
        writing it to its sink. Output produced while the connector is paused is
        gone for good. All connectors are RUNNING by default.

        Refer to the connector documentation for more information:
            https://docs.feldera.com/connectors/orchestration#output-connectors

        :param view_name: The name of the view that the connector is attached to.
        :param connector_name: The name of the connector to pause.

        :raises FelderaAPIError: If the connector is not found, or if the pipeline is not running.
        """

        self.client.pause_output_connector(self.name, view_name, connector_name)

    def start_output_connector(self, view_name: str, connector_name: str):
        """
        Start (resume) the specified output connector.

        The connector resumes with the output the pipeline produces from this
        point on; output produced while it was paused is not replayed.

        Refer to the connector documentation for more information:
            https://docs.feldera.com/connectors/orchestration#output-connectors

        :param view_name: The name of the view that the connector is attached to.
        :param connector_name: The name of the connector to start.

        :raises FelderaAPIError: If the connector is not found, or if the pipeline is not running.
        """

        self.client.start_output_connector(self.name, view_name, connector_name)

    def input_connector_stats(
        self, table_name: str, connector_name: str
    ) -> InputEndpointStatus:
        """
        Get the status of the specified input connector.
        """
        return InputEndpointStatus.from_dict(
            self.client.input_connector_stats(self.name, table_name, connector_name)
        )

    def output_connector_stats(
        self, view_name: str, connector_name: str
    ) -> OutputEndpointStatus:
        """
        Get the status of the specified output connector.
        """
        return OutputEndpointStatus.from_dict(
            self.client.output_connector_stats(self.name, view_name, connector_name)
        )

    def listen(self, view_name: str) -> OutputHandler:
        """
        Follow the change stream (i.e., the output) of the provided view.
        Returns an output handle to read the changes.

        When the pipeline is stopped, the handle is dropped.

        The handle will only receive changes from the point in time when the listener is created.
        In order to receive all changes since the pipeline started, you can create the pipeline in the `PAUSED` state
        using :meth:`start_paused`, attach listeners and unpause the pipeline using :meth:`resume`.

        To read the changes that one input caused, pass the input's completion
        token to :meth:`.OutputHandler.wait_for_token` before reading the handle.

        :param view_name: The name of the view to listen to.
        """

        if self.status() not in [
            PipelineStatus.PAUSED,
            PipelineStatus.RUNNING,
            PipelineStatus.CONCURRENTBOOTSTRAPPING,
            PipelineStatus.SYNCHRONIZING,
        ]:
            raise RuntimeError("Pipeline must be running or paused to listen to output")

        handler = OutputHandler(self.client, self.name, view_name)
        handler.start()

        return handler

    def foreach_chunk(
        self, view_name: str, callback: Callable[[pandas.DataFrame, int], None]
    ):
        """
        Run the given callback on each chunk of the output of the specified view.

        The callback will only receive changes from the point in time when the listener is created.
        In order to receive all changes since the pipeline started, you can create the pipeline in the `PAUSED` state
        using :meth:`start_paused`, attach listeners and unpause the pipeline using :meth:`resume`.

        :param view_name: The name of the view.
        :param callback: The callback to run on each chunk. The callback should take two arguments:

                - **chunk**  -> The chunk as a pandas DataFrame
                - **seq_no** -> The sequence number. The sequence number is a monotonically increasing integer that
                  starts from 0. Note that the sequence number is unique for each chunk, but not necessarily contiguous.

        Please note that the callback is run in a separate thread, so it should be thread-safe.
        Please note that the callback should not block for a long time, as by default, backpressure is enabled and
        will block the pipeline.

        .. note::
            - The callback must be thread-safe as it will be run in a separate thread.

        """

        if self.status() not in [
            PipelineStatus.RUNNING,
            PipelineStatus.PAUSED,
            PipelineStatus.CONCURRENTBOOTSTRAPPING,
            PipelineStatus.SYNCHRONIZING,
        ]:
            raise RuntimeError("Pipeline must be running or paused to listen to output")

        event = Event()
        handler = CallbackRunner(
            self.client, self.name, view_name, callback, lambda exception: None, event
        )
        handler.start()
        event.wait()

    # Statuses in which `wait_for_completion` waits for the pipeline.
    _WAIT_FOR_COMPLETION_STATUSES = (
        PipelineStatus.RUNNING,
        PipelineStatus.INITIALIZING,
        PipelineStatus.PROVISIONING,
        PipelineStatus.BOOTSTRAPPING,
        PipelineStatus.CONCURRENTBOOTSTRAPPING,
        PipelineStatus.SYNCHRONIZING,
    )

    def _is_exactly_once(self) -> bool:
        """True if the pipeline uses exactly-once fault tolerance, which
        recovers all of its input after a restart."""
        ft = self.runtime_config().__dict__.get("fault_tolerance") or {}
        return ft.get("model") == "exactly_once"

    def _not_running_error(self, status: PipelineStatus) -> RuntimeError:
        """The error for a pipeline that is not in a status to complete."""
        msg = f"Pipeline must be running to wait for completion (status: {status.name}"
        try:
            details = self.deployment_runtime_status_details()
        except FelderaAPIError:
            details = None
        if details:
            msg += f", details: {details}"
        return RuntimeError(msg + ")")

    def wait_for_completion(
        self,
        force_stop: bool = False,
        timeout_s: float | None = None,
        unavailable_timeout_s: float = 60.0,
    ):
        """
        Block until the pipeline has completed processing all input records.

        This method blocks until (1) all input connectors attached to the
        pipeline have finished reading their input data sources and issued
        end-of-input notifications to the pipeline, and (2) all inputs received
        from these connectors have been fully processed and corresponding
        outputs have been sent out through the output connectors.

        This method will block indefinitely if at least one of the input
        connectors attached to the pipeline is a streaming connector, such as
        Kafka, that does not issue the end-of-input notification.

        :param force_stop: If True, the pipeline will be forcibly stopped after
            completion. False by default. No checkpoints will be made.
        :param timeout_s: Optional. The maximum time (in seconds) to wait for
            the pipeline to complete. The default is None, which means wait
            indefinitely.
        :param unavailable_timeout_s: The maximum time (in seconds) to wait
            for a pipeline in the UNAVAILABLE status to become available
            again. The manager reports UNAVAILABLE when one status probe
            fails, for example when the node is overloaded, so this status
            is usually transient. 60 seconds by default.

        :raises RuntimeError: If the pipeline is not running, stays
            UNAVAILABLE for longer than `unavailable_timeout_s`, restarts
            during the wait without exactly-once fault tolerance, or returns
            unknown metrics.
        """

        status = self.status()
        if (
            status not in self._WAIT_FOR_COMPLETION_STATUSES
            and status != PipelineStatus.UNAVAILABLE
        ):
            raise self._not_running_error(status)

        start_time = time.monotonic()
        unavailable_since: Optional[float] = None
        first_incarnation: Optional[UUID] = None
        # Reused by the warning message below; is_complete() would fetch and
        # discard the same stats, hiding whether the wait is stalled or just
        # slow (e.g. mid-transaction-commit).
        latest_stats: Optional[PipelineStatistics] = None
        wait_for_completion = LongOperationWarning(
            logger,
            lambda elapsed: (
                f"still waiting for pipeline {self.name} to complete, "
                f"waited {elapsed:.1f} seconds ({latest_stats.global_metrics.progress_summary()})"
            ),
            lambda elapsed: (
                f"pipeline {self.name} completed after {elapsed:.1f} seconds"
            ),
        )

        while True:
            if timeout_s is not None:
                elapsed = time.monotonic() - start_time
                if elapsed > timeout_s:
                    raise TimeoutError(
                        f"timeout ({timeout_s}s) reached while waiting for"
                        f" pipeline '{self.name}' to complete"
                    )

            try:
                latest_stats = self.stats()
            except (
                FelderaAPIError,
                FelderaTimeoutError,
                FelderaCommunicationError,
            ) as err:
                status = self.status()
                if status in self._WAIT_FOR_COMPLETION_STATUSES:
                    raise
                if status != PipelineStatus.UNAVAILABLE:
                    raise self._not_running_error(status) from err
                now = time.monotonic()
                if unavailable_since is None:
                    unavailable_since = now
                elif now - unavailable_since > unavailable_timeout_s:
                    raise self._not_running_error(status) from err
                time.sleep(1)
                continue
            unavailable_since = None

            # Without exactly-once fault tolerance, a restarted pipeline can
            # lose input, so its completion does not cover what we wait for.
            incarnation = latest_stats.global_metrics.incarnation_uuid
            if first_incarnation is None:
                first_incarnation = incarnation
            elif incarnation != first_incarnation:
                if not self._is_exactly_once():
                    raise RuntimeError(
                        f"pipeline '{self.name}' restarted while waiting for"
                        f" completion (incarnation {first_incarnation} became"
                        f" {incarnation}) without exactly-once fault"
                        " tolerance; input received since the last"
                        " checkpoint may be lost"
                    )
                logger.info(
                    "pipeline %s restarted while waiting for completion"
                    " (incarnation %s became %s); exactly-once fault tolerance"
                    " replays its input",
                    self.name,
                    first_incarnation,
                    incarnation,
                )
                first_incarnation = incarnation

            pipeline_complete: Optional[bool] = (
                latest_stats.global_metrics.pipeline_complete
            )
            if pipeline_complete is None:
                raise RuntimeError(
                    "received unknown metrics from the pipeline, pipeline_complete is None"
                )
            elif pipeline_complete:
                wait_for_completion.done()
                break

            wait_for_completion.check()
            time.sleep(1)

        if force_stop:
            self.stop(force=True)

    def is_complete(self) -> bool:
        """
        Check if the pipeline has completed processing all input records.

        Returns True if (1) all input connectors attached to the
        pipeline have finished reading their input data sources and issued
        end-of-input notifications to the pipeline, and (2) all inputs received
        from these connectors have been fully processed and corresponding
        outputs have been sent out through the output connectors.
        """

        return self.stats().global_metrics.pipeline_complete

    def wait_for_idle(
        self,
        idle_interval_s: float = 5.0,
        timeout_s: float | None = None,
        poll_interval_s: float = 0.2,
    ):
        """
        Wait for the pipeline to become idle and then returns.

        .. deprecated::
           `wait_for_idle` is deprecated because it is racy. Do not use it
           in new code. Replace call sites with a deterministic wait:

           - :meth:`.Pipeline.input_json` (``wait=True``, the default) or
             :meth:`.Pipeline.wait_for_token` for HTTP ingress / a specific
             input connector
           - :meth:`.Pipeline.execute` with ``wait=True`` for ad-hoc writes
           - :meth:`.Pipeline.wait_for_completion` only when every input
             connector is bounded and issues end-of-input

           See https://docs.feldera.com/connectors/completion-tokens/

        Idle is defined as a sufficiently long interval in which the number of
        input and processed records reported by the pipeline do not change, and
        they equal each other (thus, all input records present at the pipeline
        have been processed).

        A paused pipeline does not process the input that its connectors
        buffered, so for a paused pipeline, this function counts that input
        as if it were processed.  The exception is input that HTTP input
        connectors buffered, such as forced input from `input_json()`: a
        paused pipeline processes it, so this function waits for it.

        :param idle_interval_s: Idle interval duration (default is 5.0 seconds).
        :param timeout_s: Timeout waiting for idle (`None` = no timeout is enforced).
        :param poll_interval_s: Polling interval, should be set substantially
            smaller than the idle interval (default is 0.2 seconds).
        :raises ValueError: If idle interval is larger than timeout, poll interval
            is larger than timeout, or poll interval is larger than idle interval.
        :raises RuntimeError: If the metrics are missing or the timeout was
            reached.
        """
        warnings.warn(
            "Pipeline.wait_for_idle() is deprecated and racy. Use "
            "completion tokens (input_json wait=True, execute wait=True, "
            "or wait_for_token) or wait_for_completion for bounded inputs.",
            DeprecationWarning,
            stacklevel=2,
        )
        if timeout_s is not None and idle_interval_s > timeout_s:
            raise ValueError(
                f"idle interval ({idle_interval_s}s) cannot be larger than"
                f" timeout ({timeout_s}s)"
            )
        if timeout_s is not None and poll_interval_s > timeout_s:
            raise ValueError(
                f"poll interval ({poll_interval_s}s) cannot be larger than"
                f" timeout ({timeout_s}s)"
            )
        if poll_interval_s > idle_interval_s:
            raise ValueError(
                f"poll interval ({poll_interval_s}s) cannot be larger "
                f"than idle interval ({idle_interval_s}s)"
            )

        start_time_s = time.monotonic()
        idle_started_s = None
        prev = (0, 0, 0)
        while True:
            now_s = time.monotonic()

            # Metrics retrieval
            stats = self.stats()
            metrics = stats.global_metrics
            total_input_records = metrics.total_input_records
            total_processed_records = metrics.total_processed_records
            if metrics.total_input_records is None:
                raise RuntimeError(
                    "total_input_records is missing from the pipeline metrics"
                )
            if metrics.total_processed_records is None:
                raise RuntimeError(
                    """total_processed_records is missing from the pipeline \
metrics"""
                )

            # A paused pipeline holds buffered input until it resumes, except
            # in HTTP input connectors, which it still polls.
            buffered = metrics.buffered_input_records or 0
            held = 0
            if metrics.state == PipelineStatus.PAUSED:
                held = sum(
                    (i.metrics.buffered_records or 0)
                    for i in stats.inputs
                    if ".api-ingress-" not in (i.endpoint_name or "")
                )

            # Idle check
            current = (total_input_records, total_processed_records, buffered)
            unchanged = prev == current
            equal = total_input_records == total_processed_records + held
            prev = current
            if unchanged and equal:
                if idle_started_s is None:
                    idle_started_s = now_s
            else:
                idle_started_s = None
            if idle_started_s is not None and now_s - idle_started_s >= idle_interval_s:
                return

            # Timeout
            if timeout_s is not None and now_s - start_time_s >= timeout_s:
                raise RuntimeError(f"waiting for idle reached timeout ({timeout_s}s)")
            time.sleep(poll_interval_s)

    def _wait_for_adhoc_write(
        self, poll_interval_s: float = 0.1, timeout_s: float | None = None
    ):
        """
        Block until every record currently in the circuit has been processed
        to completion.

        This backs the ``wait`` option of :meth:`.query` and :meth:`.execute`.
        An ad-hoc ``INSERT`` returns once its records have been
        pushed to the circuit, but not necessarily once the circuit has
        processed them, so a subsequent ad-hoc ``SELECT`` is not guaranteed to
        observe the write. To close that gap, this method snapshots the number
        of records that have entered the circuit
        (``total_input_records - buffered_input_records``) and polls until the
        pipeline reports at least that many records completed. The write's
        records are part of that count, because the ``/query`` endpoint pushes
        them to the circuit before returning.

        The metric polled is ``total_completed_records``, so "completed" means
        more than just visible to ad-hoc queries: a record is counted only once
        the DBSP engine has processed it *and* every output connector has
        processed the outputs derived from it. Therefore, when this method
        returns, both of the following hold for the write:

        - ad-hoc queries reflect the updates, and
        - all output connectors have processed (sent out) the outputs the
          updates produced.

        :param poll_interval_s: Interval between ``/stats`` polls.
        :param timeout_s: Maximum time to wait, or ``None`` to wait
            indefinitely.
        :raises TimeoutError: If ``timeout_s`` elapses before the records are
            processed.
        """

        metrics = self.stats().global_metrics
        target = metrics.total_input_records - metrics.buffered_input_records

        start_s = time.monotonic()
        while self.stats().global_metrics.total_completed_records < target:
            if timeout_s is not None and time.monotonic() - start_s >= timeout_s:
                raise TimeoutError(
                    f"timeout ({timeout_s}s) reached while waiting for an ad-hoc"
                    f" write on pipeline '{self.name}' to be processed"
                )
            time.sleep(poll_interval_s)

    def activate(
        self, wait: bool = True, timeout_s: Optional[float] = None
    ) -> Optional[PipelineStatus]:
        """
        Activates the pipeline when starting from STANDBY mode. Only applicable
        when the pipeline is starting from a checkpoint in object store.

        :param wait: Set True to wait for the pipeline to activate. True by
            default
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to pause.
        """

        return self.client.activate_pipeline(self.name, wait=wait, timeout_s=timeout_s)

    def start(
        self,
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
        .. _start:

        Starts this pipeline.

        - The pipeline must be in STOPPED state to start.
        - If the pipeline is in any other state, an error will be raised.
        - If the pipeline is in PAUSED state, use `.meth:resume` instead.

        :param bootstrap_policy: The bootstrap policy to use.
        :param silent_bootstrap: Set True to bootstrap the pipeline with output connectors disabled. False by default.
        :param concurrent_bootstrap: Set True to bootstrap new and modified views
            concurrently, keeping the pre-existing views live while the new ones
            backfill in the background. Mutually exclusive with
            `silent_bootstrap`. False by default.
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to start.
        :param wait: Set True to wait for the pipeline to start. True by default
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload. Use it
            with `bootstrap_policy=BootstrapPolicy.ALLOW` and `wait=True`.
            If a table is modified, bootstrapping will reload the table: it truncates the table and
            resets its input connectors. Write each name exactly as the pipeline
            reports it in the approval diff: an unquoted SQL name in lowercase,
            a quoted name without its quotes. For example, write `t1` for
            `CREATE TABLE T1` and `MyTable` for `CREATE TABLE "MyTable"`.
            None by default: ALLOW bootstraps without a check. If no tables are
            acceptable to reload, set `reloadable_tables=[]`.
        :param staged_program_version: Start with the staged program of this
            version instead of the active program: see :meth:`stage`.
        :raises RuntimeError: If the pipeline is not in STOPPED state.
        :raises TableReloadNotAllowedError: If a modified table is not in
            `reloadable_tables`, or the pipeline cannot compute the program
            diff. The pipeline stays in the AWAITINGAPPROVAL state: call
            `approve()` to bootstrap or `stop(force=True)` to reject.
        :raises ValueError: If `reloadable_tables` is set with a bootstrap
            policy other than ALLOW, or with `wait=False`.
        """

        self.client.start_pipeline(
            self.name,
            bootstrap_policy=bootstrap_policy,
            silent_bootstrap=silent_bootstrap,
            concurrent_bootstrap=concurrent_bootstrap,
            wait=wait,
            timeout_s=timeout_s,
            dismiss_error=dismiss_error,
            reloadable_tables=reloadable_tables,
            staged_program_version=staged_program_version,
        )

    def start_paused(
        self,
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
        Starts the pipeline in the paused state.

        :param bootstrap_policy: The bootstrap policy to use.
        :param silent_bootstrap: Set True to bootstrap the pipeline with output connectors disabled. False by default.
        :param concurrent_bootstrap: Set True to bootstrap new and modified views
            concurrently, keeping the pre-existing views live while the new ones
            backfill in the background. Mutually exclusive with
            `silent_bootstrap`. False by default.
        :param wait: Set True to wait for the pipeline to start. True by default.
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to start (defaults to `None` = no timeout is enforced).
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload. See
            :meth:`start`.
        :param staged_program_version: Start with the staged program of this
            version instead of the active program: see :meth:`stage`.
        """

        return self.client.start_pipeline_as_paused(
            self.name,
            bootstrap_policy=bootstrap_policy,
            silent_bootstrap=silent_bootstrap,
            concurrent_bootstrap=concurrent_bootstrap,
            wait=wait,
            timeout_s=timeout_s,
            dismiss_error=dismiss_error,
            reloadable_tables=reloadable_tables,
            staged_program_version=staged_program_version,
        )

    def start_standby(
        self,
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
        Starts the pipeline in the standby state.

        :param bootstrap_policy: The bootstrap policy to use.
        :param silent_bootstrap: Set True to bootstrap the pipeline with output connectors disabled. False by default.
        :param concurrent_bootstrap: Set True to bootstrap new and modified views
            concurrently, keeping the pre-existing views live while the new ones
            backfill in the background. Mutually exclusive with
            `silent_bootstrap`. False by default.
        :param wait: Set True to wait for the pipeline to start. True by default.
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to start (defaults to `None` = no timeout is enforced).
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload. See
            :meth:`start`.
        :param staged_program_version: Start with the staged program of this
            version instead of the active program: see :meth:`stage`.
        """

        self.client.start_pipeline_as_standby(
            self.name,
            bootstrap_policy=bootstrap_policy,
            silent_bootstrap=silent_bootstrap,
            concurrent_bootstrap=concurrent_bootstrap,
            wait=wait,
            timeout_s=timeout_s,
            dismiss_error=dismiss_error,
            reloadable_tables=reloadable_tables,
            staged_program_version=staged_program_version,
        )

    def restart(
        self,
        bootstrap_policy: Optional[BootstrapPolicy] = None,
        silent_bootstrap: bool = False,
        concurrent_bootstrap: bool = False,
        timeout_s: Optional[float] = None,
        dismiss_error: bool = True,
        reloadable_tables: Optional[List[str]] = None,
    ):
        """
        Restarts the pipeline.

        This method forcibly **STOPS** the pipeline regardless of its current
        state and then starts it again. No checkpoints are made when stopping
        the pipeline.

        :param bootstrap_policy: The bootstrap policy to use.
        :param silent_bootstrap: Set True to bootstrap the pipeline with output connectors disabled. False by default.
        :param concurrent_bootstrap: Set True to bootstrap new and modified views
            concurrently, keeping the pre-existing views live while the new ones
            backfill in the background. Mutually exclusive with
            `silent_bootstrap`. False by default.
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to restart.
        :param dismiss_error: Set True to dismiss any deployment error before starting;
            set False to make it fail in that case. True by default.
        :param reloadable_tables: Tables that bootstrapping may reload. See
            :meth:`start`.
        """

        self.stop(force=True, timeout_s=timeout_s)
        self.start(
            bootstrap_policy=bootstrap_policy,
            silent_bootstrap=silent_bootstrap,
            concurrent_bootstrap=concurrent_bootstrap,
            timeout_s=timeout_s,
            dismiss_error=dismiss_error,
            reloadable_tables=reloadable_tables,
        )

    def pause(self, wait: bool = True, timeout_s: Optional[float] = None):
        """
        Pause the pipeline.

        The pipeline can only transition to the PAUSED state from the RUNNING
        state. If the pipeline is already paused, it will remain in the PAUSED
        state.

        A paused pipeline does not process the input that its connectors
        buffered. The exceptions are input in HTTP input connectors, such as
        forced input from :meth:`.input_json`, and the cases listed under
        "Pausing a pipeline" in the testing guide, such as a transaction
        commit. When this function waits, it returns after the step that was
        in progress at the time of the pause is complete. A transaction commit
        that was in progress at the pause still finishes after that, which
        changes the views.

        :param wait: Set True to wait for the pipeline to pause. True by default
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to pause.
        """

        self.client.pause_pipeline(self.name, wait=wait, timeout_s=timeout_s)

    def stop(self, force: bool, wait: bool = True, timeout_s: Optional[float] = None):
        """
        Stops the pipeline.

        Stops the pipeline regardless of its current state.

        :param force: Set True to immediately scale compute resources to zero.
            Set False to automatically checkpoint before stopping.
        :param wait: Set True to gracefully shutdown listeners and wait for the
            pipeline to stop. True by default.
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to stop.
        """

        self.client.stop_pipeline(
            self.name, force=force, wait=wait, timeout_s=timeout_s
        )

    def dismiss_error(self):
        """
        Dismisses the `deployment_error` of the pipeline.
        """

        self.client.dismiss_error_pipeline(self.name)

    def approve(
        self,
        silent_bootstrap: bool = False,
        concurrent_bootstrap: bool = False,
    ):
        """
        Approves the pipeline to proceed with bootstrapping.

        This method is used when a pipeline has been started with
        `bootstrap_policy=BootstrapPolicy.AWAIT_APPROVAL` and is currently in the
        AWAITINGAPPROVAL state. The pipeline will wait for explicit user approval
        before proceeding with the bootstrapping process.

        :param silent_bootstrap: Set True to bootstrap with output connectors
            disabled, so no records are emitted during the bootstrap phase.
            False by default.
        :param concurrent_bootstrap: Set True to bootstrap new and modified views
            concurrently, keeping the pre-existing views live while the new ones
            backfill in the background. Mutually exclusive with
            `silent_bootstrap`. False by default.
        """

        self.client.approve_pipeline(
            self.name,
            silent_bootstrap=silent_bootstrap,
            concurrent_bootstrap=concurrent_bootstrap,
        )

    def resume(self, wait: bool = True, timeout_s: Optional[float] = None):
        """
        Resumes the pipeline from the PAUSED state. If the pipeline is already
        running, it will remain in the RUNNING state.

        :param wait: Set True to wait for the pipeline to resume. True by default
        :param timeout_s: The maximum time (in seconds) to wait for the
            pipeline to resume.
        """

        self.client.resume_pipeline(self.name, wait=wait, timeout_s=timeout_s)

    def advance_clock(self, delta_ms: Optional[int] = None) -> Dict[str, int | str]:
        """
        Advance the externally-driven `NOW()` clock and return its new value.

        Requires `dev_tweaks.now_http_driven = True` on this pipeline.
        Forward-only: `delta_ms` must be non-negative.

        :param delta_ms: Milliseconds to add to `NOW()`.  ``0`` reads the
            current value without moving the clock; ``None`` (the default)
            advances by one ``clock_resolution`` (one configured tick).
            Any non-zero value rounds up to the next ``clock_resolution``
            boundary, so a sub-resolution delta still moves the clock by
            one full tick.

        The returned ``now_ms`` is the value the worker will emit on its
        next pipeline step; queries against materialized views may
        observe the previous ``NOW()`` until that step completes.  Poll
        the view if you need read-after-write semantics.

        A paused pipeline takes the new value when it resumes, or earlier if
        it commits a transaction: from a :meth:`.commit_transaction` request
        until the commit starts, it polls all its connectors, the clock
        included.  Otherwise, while the pipeline is paused, the views keep the
        previous ``NOW()``, so do not poll the view for the new value until
        after :meth:`.resume`.

        :return: A dict ``{"now_ms": <int>, "now": <RFC 3339 str>}``.

        :raises FelderaAPIError: If the clock is not in http-driven mode,
            the body is malformed, or the pipeline is not running.
        """

        return self.client.advance_clock(self.name, delta_ms)

    def diff(
        self,
        program_code: Optional[str] = None,
        runtime_version: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Compute the diff between this pipeline's current program and a proposed
        new version, without modifying or restarting the pipeline.

        The diff lists the tables, views, and connectors that would be added,
        removed, or modified. It is the same diff shown when approving changes
        during bootstrapping, so it lets you preview the effect of a change
        before applying it.

        The baseline is this pipeline's currently configured program compiled
        with its runtime, not necessarily the program in the latest checkpoint
        (which may have been produced by a different program or runtime).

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

        return self.client.pipeline_diff(
            self.name,
            program_code=program_code,
            runtime_version=runtime_version,
        )

    def start_transaction(self) -> int:
        """
        Start a new transaction.

        :return: Transaction ID.

        :raises FelderaAPIError: If the pipeline fails to start a transaction, e.g., if the pipeline is not running or
            there is already an active transaction.
        """

        return self.client.start_transaction(self.name)

    def start_transaction_response(self) -> dict:
        """
        Start a new transaction, returning the full response.

        :return: dict with `transaction_id` and `incarnation_uuid`; pass both
            to `commit_transaction`.  Transaction IDs start again when the
            pipeline restarts, so `incarnation_uuid` prevents a commit of
            another transaction with the same ID.

        :raises FelderaAPIError: If the pipeline fails to start a transaction, e.g., if the pipeline is not running or
            there is already an active transaction.
        """

        return self.client.start_transaction_response(self.name)

    def commit_transaction(
        self,
        transaction_id: Optional[int] = None,
        wait: bool = True,
        timeout_s: Optional[float] = None,
        poll_interval_s: float = 0.5,
        incarnation_uuid: Optional[str] = None,
    ):
        """
        Commit the currently active transaction.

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

        self.client.commit_transaction(
            self.name,
            transaction_id,
            wait,
            timeout_s,
            poll_interval_s=poll_interval_s,
            incarnation_uuid=incarnation_uuid,
        )

    def transaction_status(self) -> TransactionStatus:
        """
        Get pipeline's transaction handling status.

        :return: Current transaction handling status of the pipeline.

        :raises FelderaAPIError: If pipeline's status couldn't be read, e.g., because the pipeline is not currently running.
        """

        return self.stats().global_metrics.transaction_status

    def transaction_id(self) -> Optional[int]:
        """
        Gets the ID of the transaction that the pipeline runs or commits now,
        or None if there is no such transaction.  This is the transaction
        that `transaction_status` describes.

        This can be a different transaction than the one that
        `start_transaction` started: an earlier transaction, for example one
        that a connector started, can still be committing.  To commit a
        transaction, use the ID that `start_transaction` returned.

        :return: The ID of the transaction.
        """

        transaction_id = self.stats().global_metrics.transaction_id

        if transaction_id == 0:
            return None
        else:
            return transaction_id

    def delete(self, clear_storage: bool = False):
        """
        Deletes the pipeline.

        The pipeline must be stopped, and the storage cleared before it can be
        deleted.

        :param clear_storage: True if the storage should be cleared before
            deletion. False by default

        :raises FelderaAPIError: If the pipeline is not in STOPPED state or the
            storage is still bound.
        """

        if clear_storage:
            self.clear_storage()
        self.client.delete_pipeline(self.name)

    @staticmethod
    def get(name: str, client: FelderaClient) -> "Pipeline":
        """
        Get the pipeline if it exists.

        :param name: The name of the pipeline.
        :param client: The FelderaClient instance.
        """

        try:
            inner = client.get_pipeline(name, PipelineFieldSelector.ALL)
            return Pipeline._from_inner(inner, client)
        except FelderaAPIError as err:
            if err.status_code == 404:
                err.message = f"Pipeline with name {name} not found"
                raise err

    @staticmethod
    def all(client: FelderaClient) -> List["Pipeline"]:
        """
        Get all pipelines.

        :param client: The FelderaClient instance.
        :return: A list of Pipeline objects.
        """

        return [Pipeline._from_inner(p, client) for p in client.pipelines()]

    def checkpoint(self, wait: bool = False, timeout_s: Optional[float] = None) -> int:
        """
        Checkpoints this pipeline, returning just the checkpoint sequence
        number.

        This is for backward compatibility: `checkpoint_response` is a
        better choice for a caller that plans to check the checkpoint's
        status itself later (e.g. after this call returns with
        `wait=False`), since it also returns the `incarnation_uuid` needed
        for that later check to detect a pipeline restart in between.

        :param wait: If true, will block until the checkpoint completes.
        :param timeout_s: The maximum time (in seconds) to wait for the
            checkpoint to complete (defaults to `None` = no timeout is enforced).

        :return: The checkpoint sequence number.

        :raises FelderaAPIError: If enterprise features are not enabled.
        :raises RuntimeError: If `wait` is true and the checkpoint fails.
        """

        return int(
            self.checkpoint_response(wait=wait, timeout_s=timeout_s)[
                "checkpoint_sequence_number"
            ]
        )

    def checkpoint_response(
        self, wait: bool = False, timeout_s: Optional[float] = None
    ) -> dict:
        """
        Checkpoints this pipeline, returning the full response.

        :param wait: If true, will block until the checkpoint completes.
        :param timeout_s: The maximum time (in seconds) to wait for the
            checkpoint to complete (defaults to `None` = no timeout is enforced).

        :return: dict with `checkpoint_sequence_number` and
            `incarnation_uuid`; pass the latter to `checkpoint_status` to
            detect a pipeline restart between this call and a later status
            check.

        :raises FelderaAPIError: If enterprise features are not enabled.
        :raises RuntimeError: If `wait` is true and the checkpoint fails.
        """

        resp = self.client.checkpoint_pipeline_response(self.name)
        seq = int(resp["checkpoint_sequence_number"])
        incarnation_uuid = resp.get("incarnation_uuid")

        if not wait:
            return resp

        start = time.monotonic()

        while True:
            elapsed = time.monotonic() - start
            if timeout_s is not None and elapsed > timeout_s:
                raise TimeoutError(
                    f"""timeout ({timeout_s}s) reached while waiting for \
pipeline '{self.name}' to make checkpoint '{seq}'"""
                )
            try:
                status = self.checkpoint_status(seq, incarnation_uuid)
            except FelderaAPIError as e:
                if e.error_code == "IncarnationUuidMismatch":
                    # The pipeline restarted since the checkpoint was
                    # requested; that request is gone, so start over. Sleep
                    # first so a crash-looping pipeline doesn't turn this
                    # into a tight retry loop.
                    time.sleep(0.1)
                    resp = self.client.checkpoint_pipeline_response(self.name)
                    seq = int(resp["checkpoint_sequence_number"])
                    incarnation_uuid = resp.get("incarnation_uuid")
                    continue
                raise
            if status == CheckpointStatus.Failure:
                raise RuntimeError(
                    f"failed to make checkpoint '{seq}': {status.get_error()}"
                )

            if status == CheckpointStatus.InProgress:
                time.sleep(0.1)
                continue

            return resp

    def checkpoint_status(
        self, seq: int, incarnation_uuid: Optional[str] = None
    ) -> CheckpointStatus:
        """
        Checks the status of the given checkpoint.

        :param seq: The checkpoint sequence number.
        :param incarnation_uuid: The `incarnation_uuid` returned alongside
            `seq` by `checkpoint`, if known, to allow pipeline restarts
            to be clearly reported as `IncarnationUuidMismatch`.
        """

        resp = self.client.checkpoint_pipeline_status(self.name, incarnation_uuid)
        success = resp.get("success")
        if seq == success:
            return CheckpointStatus.Success

        fail = resp.get("failure") or {}
        if seq == fail.get("sequence_number"):
            failure = CheckpointStatus.Failure
            failure.error = fail.get("error", "")
            return failure

        if (success is None) or seq > success:
            return CheckpointStatus.InProgress

        if seq < success:
            return CheckpointStatus.Unknown

    def sync_checkpoint(
        self, wait: bool = False, timeout_s: Optional[float] = None
    ) -> str:
        """
        Syncs this checkpoint to object store, returning just the
        checkpoint uuid.

        This is for backward compatibility: `sync_checkpoint_response` is
        a better choice for a caller that plans to check the sync's status
        itself later (e.g. after this call returns with `wait=False`),
        since it also returns the `incarnation_uuid` needed for that later
        check to detect a pipeline restart in between.

        :param wait: If true, will block until the checkpoint sync operation
            completes.
        :param timeout_s: The maximum time (in seconds) to wait for the
            checkpoint to complete syncing.

        :raises FelderaAPIError: If no checkpoints have been made.
        :raises RuntimeError: If syncing the checkpoint fails.
        """

        return self.sync_checkpoint_response(wait=wait, timeout_s=timeout_s)[
            "checkpoint_uuid"
        ]

    def sync_checkpoint_response(
        self, wait: bool = False, timeout_s: Optional[float] = None
    ) -> dict:
        """
        Syncs this checkpoint to object store, returning the full response.

        :param wait: If true, will block until the checkpoint sync operation
            completes.
        :param timeout_s: The maximum time (in seconds) to wait for the
            checkpoint to complete syncing.

        :return: dict with `checkpoint_uuid` and `incarnation_uuid`; pass
            the latter to `sync_checkpoint_status` to detect a pipeline
            restart between this call and a later status check.

        :raises FelderaAPIError: If no checkpoints have been made.
        :raises RuntimeError: If syncing the checkpoint fails.
        """

        resp = self.client.sync_checkpoint_response(self.name)
        uuid = resp["checkpoint_uuid"]
        incarnation_uuid = resp.get("incarnation_uuid")

        if not wait:
            return resp

        start = time.monotonic()

        while True:
            elapsed = time.monotonic() - start
            if timeout_s is not None and elapsed > timeout_s:
                raise TimeoutError(
                    f"""timeout ({timeout_s}s) reached while waiting for \
pipeline '{self.name}' to sync checkpoint '{uuid}'"""
                )
            try:
                status = self.sync_checkpoint_status(uuid, incarnation_uuid)
            except FelderaAPIError as e:
                if e.error_code == "IncarnationUuidMismatch":
                    # The pipeline restarted since the sync was requested;
                    # that request is gone, so start over. Sleep first so a
                    # crash-looping pipeline doesn't turn this into a tight
                    # retry loop.
                    time.sleep(0.1)
                    resp = self.client.sync_checkpoint_response(self.name)
                    uuid = resp["checkpoint_uuid"]
                    incarnation_uuid = resp.get("incarnation_uuid")
                    continue
                raise
            if status == CheckpointStatus.Failure:
                raise RuntimeError(
                    f"failed to sync checkpoint '{uuid}': {status.get_error()}"
                )

            if status in [CheckpointStatus.InProgress, CheckpointStatus.Unknown]:
                time.sleep(0.1)
                continue

            break

        return resp

    def remote_checkpoints(self) -> list[dict]:
        """
        Lists checkpoints available in the configured remote object storage.

        :return: A list of remote checkpoint descriptors, each containing at
            minimum a ``uuid`` field.

        :raises FelderaAPIError: If sync storage is not configured or
            enterprise features are not enabled.
        """
        return self.client.get_remote_checkpoints(self.name)

    def sync_checkpoint_status(
        self, uuid: UUID | str, incarnation_uuid: Optional[str] = None
    ) -> CheckpointStatus:
        """Checks the status of the given checkpoint sync operation.
        If the checkpoint is currently being synchronized, returns
        `CheckpointStatus.InProgress`.

        `CheckpointStatus.Unknown` means either that the pipeline is
        too old to report whether checkpoint sync is in progress, or
        such a sync never started, or its success or failure
        indication was displaced by the sync of a different
        checkpoint.

        Failures are not raised as runtime errors and must be explicitly
        checked.

        :param uuid: The checkpoint uuid.
        :param incarnation_uuid: The `incarnation_uuid` returned alongside
            `uuid` by `sync_checkpoint`, if known, to allow pipeline restarts
            to be clearly reported as `IncarnationUuidMismatch`.

        """

        # Allow a UUID object to be passed in.
        uuid = str(uuid)

        resp = self.client.sync_checkpoint_status(self.name, incarnation_uuid)
        success = resp.get("success")
        periodic = resp.get("periodic")

        running = resp.get("running")
        if running is not None and uuid in running:
            return CheckpointStatus.InProgress

        if uuid == success or uuid == periodic:
            return CheckpointStatus.Success

        fail = resp.get("failure") or {}
        if uuid == fail.get("uuid"):
            failure = CheckpointStatus.Failure
            failure.error = fail.get("error", "")
            logging.error(f"failed to sync checkpoint '{uuid}': {failure.error}")
            return failure

        if running is None:
            # The pipeline is too old to report the running checkpoint
            # sync operations, but we can make an educated guess.
            if (success is None) or UUID(uuid) > UUID(success):
                return CheckpointStatus.InProgress

        return CheckpointStatus.Unknown

    def last_successful_checkpoint_sync(self) -> UUID:
        """
        Returns the UUID of the last successfully synced checkpoint.

        :return: The UUID of the last successfully synced checkpoint.
        """

        resp = self.client.sync_checkpoint_status(self.name)
        success = resp.get("success")
        periodic = resp.get("periodic")

        if success is None and periodic is None:
            raise RuntimeError("no checkpoints have been synced yet")
        elif success is None:
            return UUID(periodic)
        elif periodic is None:
            return UUID(success)
        else:
            return max(UUID(success), UUID(periodic))

    def query(
        self, query: str, wait: bool = False
    ) -> Generator[Mapping[str, Any], None, None]:
        """
        Executes an ad-hoc SQL query on this pipeline and returns a generator
        that yields the rows of the result as Python dictionaries. For
        ``INSERT`` queries, consider using :meth:`.execute`
        instead. All floating-point numbers are deserialized as ``Decimal``
        to avoid precision loss.

        For new code, prefer :meth:`.query_arrow`: Arrow IPC keeps full
        SQL type fidelity, lets ``MAP`` keys be non-string values, and
        returns every column even when two share a name. See
        https://github.com/feldera/feldera/issues/4219.

        Note:
            You can only ``SELECT`` from materialized tables and views.

        Important:
            With the default ``wait=False`` this method is lazy: it returns a
            generator and is not evaluated until you consume the result.

        :param query: The SQL query to be executed.
        :param wait: When ``True``, block until the query's writes have been
            fully processed by the pipeline. Once the call returns, a
            subsequent ad-hoc query observes the writes (read-your-writes)
            *and* every output connector has processed the outputs the writes
            produced. This is useful for ``INSERT`` queries; it
            has no effect on a pure ``SELECT`` other than waiting for
            already-in-flight records to be processed. Setting ``wait=True``
            consumes the result eagerly. ``False`` by default for backward
            compatibility.
        :return: A generator that yields the rows of the result as Python
            dictionaries.

        :raises FelderaAPIError: If the pipeline is not in a RUNNING or PAUSED
            state.
        :raises FelderaAPIError: If querying a non materialized table or view.
        :raises FelderaAPIError: If the query is invalid.
        """

        # Delegate to the non-deprecated internal helper so calls through
        # `query()` don't surface a DeprecationWarning to user code.
        gen = self.client._query_json_stream(self.name, query)
        if not wait:
            return gen

        # Eagerly consume the result so the query's writes reach the circuit,
        # block until they are processed, then replay the collected rows.
        rows = list(gen)
        self._wait_for_adhoc_write()
        return (row for row in rows)

    def query_parquet(self, query: str, path: str):
        """
        Executes an ad-hoc SQL query on this pipeline and saves the result to
        the specified path as a parquet file. If the extension isn't `parquet`,
        it will be automatically appended to `path`.

        Note:
            You can only ``SELECT`` from materialized tables and views.

        :param query: The SQL query to be executed.
        :param path: The path of the parquet file.

        :raises FelderaAPIError: If the pipeline is not in a RUNNING or PAUSED
            state.
        :raises FelderaAPIError: If querying a non materialized table or view.
        :raises FelderaAPIError: If the query is invalid.
        """

        self.client.query_as_parquet(self.name, query, path)

    def query_arrow(self, query: str) -> Generator[pa.RecordBatch, None, None]:
        """
        Executes an ad-hoc SQL query on this pipeline and returns a generator
        that yields the result as PyArrow RecordBatches.

        Note:
            You can only ``SELECT`` from materialized tables and views.

        :param query: The SQL query to be executed.

        :raises FelderaAPIError: If the pipeline is not in a RUNNING or PAUSED
            state.
        :raises FelderaAPIError: If querying a non materialized table or view.
        :raises FelderaAPIError: If the query is invalid.

        :return: A generator that yields ``pyarrow.RecordBatch`` objects.
        """
        return self.client.query_as_arrow(self.name, query)

    def query_arrow_dicts(self, query: str) -> Generator[Mapping[str, Any], None, None]:
        """
        Executes an ad-hoc SQL query on this pipeline and returns a generator
        that yields the result as a sequence of Dictionaries.

        Note:
            You can only ``SELECT`` from materialized tables and views.

        :param query: The SQL query to be executed.

        :raises FelderaAPIError: If the pipeline is not in a RUNNING or PAUSED
            state.
        :raises FelderaAPIError: If querying a non materialized table or view.
        :raises FelderaAPIError: If the query is invalid.

        :return: A generator that yields ``pyarrow.Mapping`` objects.
        """
        batches = self.query_arrow(query)
        for batch in batches:
            for row in batch.to_pylist():
                yield row

    def query_tabular(self, query: str) -> Generator[str, None, None]:
        """
        Executes a SQL query on this pipeline and returns the result as a
        formatted string.

        Note:
            You can only ``SELECT`` from materialized tables and views.

        Important:
            This method is lazy. It returns a generator and is not evaluated
            until you consume the result.

        :param query: The SQL query to be executed.
        :return: A generator that yields a string representing the query result
            in a human-readable, tabular format.

        :raises FelderaAPIError: If the pipeline is not in a RUNNING or PAUSED
            state.
        :raises FelderaAPIError: If querying a non materialized table or view.
        :raises FelderaAPIError: If the query is invalid.
        """

        return self.client.query_as_text(self.name, query)

    def query_hash(self, query: str):
        """
        Executes an ad-hoc SQL query on this pipeline and returns the result
        as a hash of the result set. This is useful for quickly checking
        if the result set has changed without retrieving the entire result.

        Note:
            For a stable hash, the query must be deterministic which means
            it should be sorted.

        Note:
            The hash identifies a result set within one Feldera release. It
            is built on DataFusion's row hash, so a Feldera upgrade can
            change it for unchanged data; compare hashes taken from the same
            release.

        :param query: The SQL query to be executed.

        :raises FelderaAPIError: If the pipeline is not in a RUNNING or PAUSED
            state.
        :raises FelderaAPIError: If querying a non materialized table or view.
        :raises FelderaAPIError: If the query is invalid.
        """
        return self.client.query_as_hash(self.name, query)

    def execute(self, query: str, wait: bool = False):
        """
        Executes an ad-hoc SQL query on the current pipeline, discarding its
        result. Unlike the :meth:`.query` method which returns a generator for
        retrieving query results lazily, this method processes the query
        eagerly and fully before returning.

        This method is suitable for SQL operations like ``INSERT``
        where the user needs confirmation of successful query
        execution, but does not require the query result. If the query fails,
        an exception will be raised.

        Important:
            If you try to ``INSERT`` data into a table while the pipeline is
            paused, it will block until the pipeline is resumed.  Ad-hoc
            queries cannot delete data.

        :param query: The SQL query to be executed.
        :param wait: When ``True``, block until the query's writes have been
            fully processed by the pipeline. Once the call returns, a
            subsequent ad-hoc query observes the writes (read-your-writes)
            *and* every output connector has processed the outputs the writes
            produced. ``False`` by default for backward compatibility.

        :raises FelderaAPIError: If the pipeline is not in a RUNNING state.
        :raises FelderaAPIError: If the query is invalid.
        """

        gen = self.query_tabular(query)
        deque(gen, maxlen=0)
        if wait:
            self._wait_for_adhoc_write()

    def clear_storage(
        self,
        wait: bool = True,
        timeout_s: float | None = None,
        poll_interval_s: float = 0.25,
    ):
        """
        Clears the storage of the pipeline.
        Once started, this action cannot be canceled, and will delete all the pipeline storage.

        :param wait: Set `True` to wait for the pipeline storage to become cleared,
            or set `False` to immediately return. Default is `True`.
        :param timeout_s: Timeout waiting for storage to become cleared.
            `None` = no timeout is enforced (default). Not used if `wait=False`.
        :param poll_interval_s: Polling interval at which to check while waiting
            if storage is cleared (default is every 0.25 seconds). Not used if `wait=False`.
        """

        self.client.clear_storage(
            self.name, wait=wait, timeout_s=timeout_s, poll_interval_s=poll_interval_s
        )

    @property
    def name(self) -> str:
        """
        Return the name of the pipeline.
        """

        return self._inner.name

    def program_code(self) -> str:
        """
        Return the program SQL code of the pipeline.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.program_code

    def modify(
        self,
        sql: Optional[str] = None,
        udf_rust: Optional[str] = None,
        udf_toml: Optional[str] = None,
        program_config: Optional[Mapping[str, Any]] = None,
        runtime_config: Optional[Mapping[str, Any]] = None,
        description: Optional[str] = None,
        tags: Optional[List[str]] = None,
    ):
        """
        Modify the pipeline.

        Modify the values of pipeline attributes: SQL code, UDF Rust code,
        UDF Rust dependencies (TOML), program config, runtime config,
        description, and tags. Only the provided attributes will be modified.
        Other attributes will remain unchanged.

        Most attributes require the pipeline to be in the STOPPED state to be
        modified. The ``description`` and ``tags`` are an exception: they can be
        modified at any time, as they have no effect on the deployed pipeline.

        :raises FelderaAPIError: If a non-metadata attribute is modified while
            the pipeline is not in a STOPPED state.
        """

        self.client.patch_pipeline(
            name=self._inner.name,
            sql=sql,
            udf_rust=udf_rust,
            udf_toml=udf_toml,
            program_config=program_config,
            runtime_config=runtime_config,
            description=description,
            tags=tags,
        )

    def stage(
        self,
        sql: Optional[str] = None,
        udf_rust: Optional[str] = None,
        udf_toml: Optional[str] = None,
        program_config: Optional[Mapping[str, Any]] = None,
        wait: bool = True,
        timeout_s: Optional[float] = None,
    ) -> Optional[int]:
        """
        Stage a program that replaces the active program at the next start.

        The staged program compiles while the pipeline continues to run the
        active program. To make it active, stop the pipeline and give the
        returned version to :meth:`start` as ``staged_program_version``. The
        start then does not compile. Requires the unstable feature
        ``staged_program``.

        Only the provided attributes change. The others keep their staged
        value, or their active value if no program is staged.

        :param sql: The SQL code of the program.
        :param udf_rust: The Rust code of the user-defined functions.
        :param udf_toml: The Rust dependencies of the user-defined functions,
            in ``Cargo.toml`` format.
        :param program_config: The compilation configuration of the program.
        :param wait: Set True to wait until the staged program compiles. True
            by default.
        :param timeout_s: The maximum time in seconds to wait for the
            compilation. ``None`` waits without a limit.
        :return: The version of the staged program, or ``None`` if the program
            is the same as the active program. Then the pipeline has no staged
            program.
        :raises RuntimeError: If ``wait`` is True and the staged program fails
            to compile, or a different program replaces it during the wait.
        """

        staged = self.client.stage_program(
            self.name,
            sql=sql,
            udf_rust=udf_rust,
            udf_toml=udf_toml,
            program_config=program_config,
        )
        if staged is None:
            return None
        if wait:
            staged = self.client.wait_for_staged_program(
                self.name, timeout_s, expected=staged
            )
        return staged["program_version"]

    def staged_program(self) -> Optional[dict]:
        """
        Return the staged program of the pipeline, or ``None`` if no program is
        staged. See :meth:`stage`.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return getattr(self._inner, "staged_program", None)

    def discard_staged_program(self):
        """
        Delete the staged program of the pipeline. The active program does not
        change.

        :raises FelderaAPIError: If the pipeline has no staged program.
        """

        self.client.discard_staged_program(self.name)

    def update_runtime(self):
        """
        Recompile a pipeline with the Feldera runtime version included in the
        currently installed Feldera platform.

        Use this endpoint after upgrading Feldera to rebuild pipelines that were
        compiled with older platform versions. In most cases, recompilation is not
        required—pipelines compiled with older versions will continue to run on the
        upgraded platform.

        Situations where recompilation may be necessary:
        - To benefit from the latest bug fixes and performance optimizations.
        - When backward-incompatible changes are introduced in Feldera. In this case,
        attempting to start a pipeline compiled with an unsupported version will
        result in an error.

        If the pipeline is already compiled with the current platform version,
        this operation is a no-op.

        Note that recompiling the pipeline with a new platform version may change its
        query plan. If the modified pipeline is started from an existing checkpoint,
        it may require bootstrapping parts of its state from scratch.  See Feldera
        documentation for details on the bootstrapping process.

        :raises FelderaAPIError: If the pipeline is not in a STOPPED state.
        """

        self.client.update_pipeline_runtime(self._inner.name)

    def storage_status(self) -> StorageStatus:
        """
        Return the storage status of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return StorageStatus.from_str(self._inner.storage_status)

    def storage_status_details(self) -> dict:
        """
        Return the storage status details of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.storage_status_details

    def program_status(self) -> ProgramStatus:
        """
        Return the program status of the pipeline.

        Program status is the status of compilation of this SQL program.
        We first compile the SQL program to Rust code, and then compile the
        Rust code to a binary.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return ProgramStatus.from_value(self._inner.program_status)

    def testing_force_update_platform_version(self, platform_version: str):
        """
        Used to simulate a pipeline compiled with a different platform version than the one currently in use.
        This is useful for testing platform upgrade behavior without actually upgrading Feldera.

        This method is only available when Feldera runs with the "testing" unstable feature enabled.
        """

        self.client.testing_force_update_platform_version(
            name=self._inner.name, platform_version=platform_version
        )

    def program_status_since(self) -> datetime:
        """
        Return the timestamp when the current program status was set.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return datetime.fromisoformat(self._inner.program_status_since)

    def platform_version(self) -> str:
        """
        Return the Feldera platform witch which the program was compiled.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.platform_version

    def udf_rust(self) -> str:
        """
        Return the Rust code for UDFs.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.udf_rust

    def udf_toml(self) -> str:
        """
        Return the Rust dependencies required by UDFs (in the TOML format).
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.udf_toml

    def program_config(self) -> Mapping[str, Any]:
        """
        Return the program config of the pipeline.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.program_config

    def runtime_config(self) -> RuntimeConfig:
        """
        Return the runtime config of the pipeline.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return RuntimeConfig.from_dict(self._inner.runtime_config)

    def set_runtime_config(self, runtime_config: RuntimeConfig):
        """Updates the runtime config of the pipeline.  The pipeline
        must be stopped.  Changing some pipeline configuration, such
        as the number of workers, requires storage to be cleared.

        For example, to set 'min_batch_size_records' on a pipeline::

            runtime_config = pipeline.runtime_config()
            runtime_config.min_batch_size_records = 500
            pipeline.set_runtime_config(runtime_config)

        """

        self.client.patch_pipeline(
            name=self._inner.name, runtime_config=runtime_config.to_dict()
        )

    def id(self) -> str:
        """
        Return the ID of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.id

    def description(self) -> str:
        """
        Return the description of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.description

    def tags(self) -> List[str]:
        """
        Return the tags of the pipeline.

        Tags are returned verbatim, including the ``|rrggbb`` color suffix the web
        console uses to encode a tag's color. Use :func:`feldera.tags.tag_display_name`
        to obtain the tag's text label.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return getattr(self._inner, "tags", [])

    def tables(self) -> List[SQLTable]:
        """
        Return the tables of the pipeline.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.tables

    def views(self) -> List[SQLView]:
        """
        Return the views of the pipeline.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.views

    def created_at(self) -> datetime:
        """
        Return the creation time of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return datetime.fromisoformat(self._inner.created_at)

    def version(self) -> int:
        """
        Return the version of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.version

    def program_version(self) -> int:
        """
        Return the program version of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.program_version

    def deployment_status_since(self) -> datetime:
        """
        Return the timestamp when the current deployment status of the pipeline
        was set.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return datetime.fromisoformat(self._inner.deployment_status_since)

    def deployment_config(self) -> Mapping[str, Any]:
        """
        Return the deployment config of the pipeline.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.deployment_config

    def bootstrap_policy(self) -> Optional[BootstrapPolicy]:
        """
        Return the bootstrap policy of the pipeline.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        if self._inner.bootstrap_policy is None:
            return None
        else:
            return BootstrapPolicy.from_str(self._inner.bootstrap_policy)

    def deployment_desired_status(self) -> DeploymentDesiredStatus:
        """
        Return the desired deployment status of the pipeline.
        This is the next state that the pipeline should transition to.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return DeploymentDesiredStatus.from_str(self._inner.deployment_desired_status)

    def deployment_resources_desired_status(self) -> DeploymentResourcesDesiredStatus:
        """
        Return the desired status of the the deployment resources.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return DeploymentResourcesDesiredStatus.from_str(
            self._inner.deployment_resources_desired_status
        )

    def deployment_resources_status(self) -> DeploymentResourcesStatus:
        """
        Return the status of the deployment resources.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return DeploymentResourcesStatus.from_str(
            self._inner.deployment_resources_status
        )

    def deployment_runtime_desired_status(self) -> DeploymentRuntimeDesiredStatus:
        """
        Return the deployment runtime desired status.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return DeploymentRuntimeDesiredStatus.from_str(
            self._inner.deployment_runtime_desired_status
        )

    def deployment_runtime_status(self) -> DeploymentRuntimeStatus:
        """
        Return the deployment runtime status.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return DeploymentRuntimeStatus.from_str(self._inner.deployment_runtime_status)

    def deployment_runtime_status_details(self) -> Optional[dict]:
        """
        Return the deployment runtime status details.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.deployment_runtime_status_details

    def deployment_error(self) -> Mapping[str, Any]:
        """
        Return the deployment error of the pipeline.
        Returns an empty string if there is no error.
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.deployment_error

    def deployment_location(self) -> str:
        """
        Return the deployment location of the pipeline.
        Deployment location is the location where the pipeline can be reached
        at runtime (a TCP port number or a URI).
        """

        self.refresh(PipelineFieldSelector.STATUS)
        return self._inner.deployment_location

    def program_info(self) -> Mapping[str, Any]:
        """
        Return the program info of the pipeline.
        This is the output returned by the SQL compiler, including: the list of
        input and output connectors, the generated Rust code for the pipeline,
        and the SQL program schema.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.program_info

    def program_error(self) -> Mapping[str, Any]:
        """
        Return the program error of the pipeline.
        If there are no errors, the `exit_code` field inside both
        `sql_compilation` and `rust_compilation` will be 0.
        """

        self.refresh(PipelineFieldSelector.ALL)
        return self._inner.program_error

    def errors(self) -> List[Mapping[str, Any]]:
        """
        Returns a list of all errors in this pipeline.
        """
        errors = []
        perr = self.program_error()
        for e in perr.keys():
            err = perr.get(e)
            if err and err.get("exit_code", 0) != 0:
                errors.append({e: err})
        derr = self.deployment_error()
        if derr:
            errors.append(derr)
        return errors

    def support_bundle(
        self,
        output_path: Optional[str] = None,
        *,
        collect: bool = True,
        limit: Optional[int] = None,
        circuit_profile: bool = True,
        heap_profile: bool = True,
        metrics: bool = True,
        logs: bool = True,
        stats: bool = True,
        pipeline_config: bool = True,
        source_code: bool = True,
        no_user_data: bool = False,
        system_config: bool = True,
        dataflow_graph: bool = True,
        pipeline_events: bool = True,
    ) -> bytes:
        """
        Generate a support bundle containing diagnostic information from this pipeline.

        This method collects various diagnostic data from the pipeline including
        circuit profile, heap profile, metrics, logs, stats, and connector statistics,
        and packages them into a single ZIP file for support purposes.

        :param output_path: Optional path to save the support bundle file. If None,
            the support bundle is only returned as bytes.
        :param collect: Whether to collect fresh data from the pipeline (default: True).
            Set to False to download only previously stored collections.
        :param limit: If set, include only the N most recent collections.
        :param circuit_profile: Whether to collect circuit profile data (default: True)
        :param heap_profile: Whether to collect heap profile data (default: True)
        :param metrics: Whether to collect metrics data (default: True)
        :param logs: Whether to collect logs data (default: True)
        :param stats: Whether to collect stats data (default: True)
        :param pipeline_config: Whether to collect pipeline configuration data (default: True)
        :param source_code: Whether the pipeline configuration includes the program
            source code (default: True). When False, the bundle removes the SQL
            program, the UDF code, the generated Rust code, and the code
            excerpts in the compiler messages from the pipeline configuration.
            The dataflow graph is a separate item, controlled by
            ``dataflow_graph``.
        :param no_user_data: Replace connector error messages that can quote data
            records with a fixed text, and remove the log lines with the target
            ``feldera_user_data``. Other log lines and other files can still contain
            records. Raises FelderaError if the instance does not support the option.
        :param system_config: Whether to collect system configuration data (default: True)
        :param dataflow_graph: Whether to collect dataflow graph (default: True)
        :param pipeline_events: Whether to collect pipeline monitor events (default: True)
        :return: The support bundle as bytes (ZIP archive)
        :raises FelderaAPIError: If the pipeline does not exist or if there's an error
        """

        # Build query parameters
        params = {}
        if not collect:
            params["collect"] = "false"
        if limit is not None:
            params["limit"] = str(limit)
        if not circuit_profile:
            params["circuit_profile"] = "false"
        if not heap_profile:
            params["heap_profile"] = "false"
        if not metrics:
            params["metrics"] = "false"
        if not logs:
            params["logs"] = "false"
        if not stats:
            params["stats"] = "false"
        if not pipeline_config:
            params["pipeline_config"] = "false"
        if not source_code:
            params["source_code"] = "false"
        if no_user_data:
            params["no_user_data"] = "true"
        if not system_config:
            params["system_config"] = "false"
        if not dataflow_graph:
            params["dataflow_graph"] = "false"
        if not pipeline_events:
            params["pipeline_events"] = "false"

        # Without a new collection, the request only reads stored data, so a
        # retry is cheap.
        support_bundle_bytes = self.client.get_pipeline_support_bundle(
            self.name, params=params, retry=not collect
        )

        if output_path is not None:
            path = pathlib.Path(output_path)

            # Ensure the file has .zip extension
            if path.suffix != ".zip":
                path = path.with_suffix(".zip")

            with open(path, "wb") as f:
                f.write(support_bundle_bytes)

            print(f"Support bundle written to {path}")

        return support_bundle_bytes

    def start_samply_profile(self, duration: int = 30):
        """
        Starts profiling this pipeline using samply.

        :param duration: The duration of the profile in seconds, from 1 to 300 (default: 30)
        :raises FelderaAPIError: If the pipeline does not exist or if there's an error
        """

        self.client.start_samply_profile(self.name, duration)

    def get_samply_profile(self, output_path: Optional[str] = None) -> bytes:
        """
        Returns the gzip file of the samply profile as bytes.

        The gzip file contains the samply profile that can be inspected by the samply tool.

        :param output_path: Optional path to save the samply profile file. If None,
            the samply profile is only returned as bytes.
        :return: The samply profile as bytes (GZIP file)
        :raises FelderaAPIError: If the pipeline does not exist or if there's an error
        """

        samply_profile_bytes = self.client.get_samply_profile(self.name)

        if output_path is not None:
            path = pathlib.Path(output_path)

            if path.suffix != ".gz":
                path = path.with_suffix(".gz")
            with open(path, "wb") as f:
                f.write(samply_profile_bytes)

            print(f"Samply profile written to {path}")

        return samply_profile_bytes

    def rebalance(self):
        """
        Initiate rebalancing.

        Initiate immediate rebalancing of the pipeline. Normally rebalancing is initiated automatically
        when the drift in the size of joined relations exceeds a threshold. This method forces the balancer
        to reevaluate and apply an optimal partitioning policy regardless of the threshold.

        This operation is a no-op unless the `adaptive_joins` feature is enabled in `dev_tweaks`.
        """

        self.client.rebalance_pipeline(self.name)

    def start_compaction(self):
        """
        Initiate immediate compaction of the pipeline's state.
        """

        self.client.start_compaction_pipeline(self.name)

    def generate_completion_token(self, table_name: str, connector_name: str) -> str:
        """
        Returns a completion token that can be passed to :meth:`.Pipeline.completion_token_status` to
        check whether the pipeline has finished processing all inputs received from the connector before
        the token was generated.
        """

        return self.client.generate_completion_token(
            self.name, table_name, connector_name
        )

    def completion_token_status(self, token: str) -> CompletionTokenStatus:
        """
        Returns the status of the completion token.
        """

        if self.client.completion_token_processed(self.name, token):
            return CompletionTokenStatus.COMPLETE
        else:
            return CompletionTokenStatus.IN_PROGRESS

    def wait_for_token(self, token: str):
        """
        Blocks until the pipeline processes all inputs represented by the completion token.

        The pipeline has then handed the resulting changes to every output
        connector.  A handle from :meth:`listen` may still be receiving them;
        :meth:`.OutputHandler.wait_for_token` waits until it has.
        """

        self.client.wait_for_token(self.name, token)

    def checkpoints(self) -> List[CheckpointMetadata]:
        """
        Returns the list of checkpoints for this pipeline.
        """

        return [
            CheckpointMetadata.from_dict(chk)
            for chk in self.client.get_checkpoints(self.name)
        ]

    def events(self, *, selector: str = "status") -> List[dict]:
        """
        Retrieves all pipeline events (status fields only).

        :param selector: (Optional) Limit the returned fields. Valid values: "all", "status" (default).

        :returns: List of pipeline events.
        """

        return self.client.get_pipeline_events(self.name, selector=selector)

    def event(self, event_id: str, *, selector: str = "status") -> dict:
        """
        Retrieves a specific pipeline event.

        :param event_id: Identifier (UUID) of the event to retrieve, or `latest` for the latest event.
        :param selector: (Optional) Limit the returned fields. Valid values: "all", "status" (default).

        :returns: Event (fields limited based on selector).
        """

        return self.client.get_pipeline_event(self.name, event_id, selector=selector)
