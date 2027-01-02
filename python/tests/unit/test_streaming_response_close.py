"""Unit tests verifying streaming HTTP responses and files are closed."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from feldera.rest.feldera_client import FelderaClient


def _make_client() -> FelderaClient:
    c = FelderaClient.__new__(FelderaClient)
    c.http = MagicMock()
    return c


def _mock_stream_response(lines):
    resp = MagicMock()
    resp.iter_lines.return_value = iter(lines)
    return resp


def _mock_content_response(chunks):
    resp = MagicMock()
    resp.iter_content.return_value = iter(chunks)
    return resp


class TestListenToPipelineClosesResponse:
    def test_closed_after_full_consumption(self):
        client = _make_client()
        resp = _mock_stream_response([b'{"a": 1}', b'{"a": 2}'])
        client.http.post.return_value = resp

        gen = client.listen_to_pipeline("p", "v", format="json")
        assert list(gen()) == [{"a": 1}, {"a": 2}]
        resp.close.assert_called_once()

    def test_closed_on_early_close(self):
        client = _make_client()
        resp = _mock_stream_response([b'{"a": 1}', b'{"a": 2}'])
        client.http.post.return_value = resp

        it = client.listen_to_pipeline("p", "v", format="json")()
        assert next(it) == {"a": 1}
        it.close()
        resp.close.assert_called_once()

    def test_closed_on_timeout(self, monkeypatch):
        client = _make_client()
        resp = _mock_stream_response([b'{"a": 1}', b'{"a": 2}'])
        client.http.post.return_value = resp

        times = iter([100.0, 102.0])
        monkeypatch.setattr(
            "feldera.rest.feldera_client.time.monotonic", lambda: next(times)
        )

        gen = client.listen_to_pipeline("p", "v", format="json", timeout=1.0)
        assert list(gen()) == []
        resp.close.assert_called_once()

    def test_closed_on_decode_error(self):
        client = _make_client()
        resp = _mock_stream_response([b"not json"])
        client.http.post.return_value = resp

        gen = client.listen_to_pipeline("p", "v", format="json")
        with pytest.raises(ValueError):
            list(gen())
        resp.close.assert_called_once()


class TestQueryAsTextClosesResponse:
    def test_closed_after_full_consumption(self):
        client = _make_client()
        resp = _mock_stream_response([b"line1", b"line2"])
        client.http.get.return_value = resp

        assert list(client.query_as_text("p", "SELECT 1")) == ["line1", "line2"]
        resp.close.assert_called_once()

    def test_closed_on_early_close(self):
        client = _make_client()
        resp = _mock_stream_response([b"line1", b"line2"])
        client.http.get.return_value = resp

        it = client.query_as_text("p", "SELECT 1")
        assert next(it) == "line1"
        it.close()
        resp.close.assert_called_once()


class TestQueryAsJsonClosesResponse:
    def test_closed_after_full_consumption(self):
        client = _make_client()
        resp = _mock_stream_response([b'{"x": 1}', b'{"x": 2}'])
        client.http.get.return_value = resp

        assert list(client._query_json_stream("p", "SELECT 1")) == [{"x": 1}, {"x": 2}]
        resp.close.assert_called_once()

    def test_closed_on_early_close(self):
        client = _make_client()
        resp = _mock_stream_response([b'{"x": 1}', b'{"x": 2}'])
        client.http.get.return_value = resp

        it = client._query_json_stream("p", "SELECT 1")
        assert next(it) == {"x": 1}
        it.close()
        resp.close.assert_called_once()

    def test_closed_on_error(self):
        client = _make_client()
        resp = _mock_stream_response([b"{bad"])
        client.http.get.return_value = resp

        with pytest.raises(ValueError):
            list(client._query_json_stream("p", "SELECT 1"))
        resp.close.assert_called_once()


class TestQueryAsParquetClosesResources:
    def test_closed_after_success(self, tmp_path: Path):
        client = _make_client()
        resp = _mock_content_response([b"PAR1", b"DATA"])
        client.http.get.return_value = resp

        out = tmp_path / "out.parquet"
        client.query_as_parquet("p", "SELECT 1", str(out))

        assert out.read_bytes() == b"PAR1DATA"
        resp.close.assert_called_once()

    def test_closed_on_stream_error(self, tmp_path: Path):
        def failing_chunks():
            yield b"PAR1"
            raise RuntimeError("stream interrupted")

        client = _make_client()
        resp = MagicMock()
        resp.iter_content.return_value = failing_chunks()
        client.http.get.return_value = resp

        out = tmp_path / "out.parquet"
        with pytest.raises(RuntimeError, match="stream interrupted"):
            client.query_as_parquet("p", "SELECT 1", str(out))

        resp.close.assert_called_once()
