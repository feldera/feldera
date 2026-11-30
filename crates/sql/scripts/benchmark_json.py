"""Compare compiler reports one relation, MIR node, source line or diagnostic at a time."""

from collections import Counter
from contextlib import contextmanager
from itertools import zip_longest
import json
import mmap
import os
import re

from benchmark_live_optimizer import artifact_json


SPACE = re.compile(rb"[ \t\r\n]*")
STRING = re.compile(rb'"(?:[^"\\]*\\.)*[^"\\]*"', re.DOTALL)
STRUCTURE = re.compile(rb'["{}\[\]]')
ATOM = re.compile(rb'[^,}\]\x20\t\r\n]+')


class IncompleteValue(ValueError):
    """A string or container extends past the available bytes."""


class JsonFile:
    def __init__(self, data):
        self.data = data
        self.pos = 3 if data[:3] == b"\xef\xbb\xbf" else 0

    def peek(self):
        self.pos = SPACE.match(self.data, self.pos).end()
        return self.data[self.pos:self.pos + 1]

    def consume(self, token):
        if self.peek() != token:
            raise ValueError(f"expected {token!r} at byte {self.pos}")
        self.pos += len(token)

    def string_end(self, start):
        match = STRING.match(self.data, start)
        if match is None:
            raise IncompleteValue(f"unterminated JSON string at byte {start}")
        return match.end()

    def span(self):
        """Locate one value. The ordinary strict JSON decoder validates its contents."""
        token = self.peek()
        start = self.pos
        if token in (b"{", b"["):
            depth = 1
            self.pos += 1
            while depth:
                match = STRUCTURE.search(self.data, self.pos)
                if match is None:
                    raise IncompleteValue(f"unterminated JSON container at byte {start}")
                token = match[0]
                self.pos = match.end()
                if token == b'"':
                    self.pos = self.string_end(match.start())
                else:
                    depth += 1 if token in (b"{", b"[") else -1
        elif token == b'"':
            self.pos = self.string_end(start)
        else:
            match = ATOM.match(self.data, start)
            if match is None:
                raise ValueError(f"expected a JSON value at byte {start}")
            self.pos = match.end()
        return slice(start, self.pos)

    def members(self, opening):
        """The caller consumes the value after each yielded name or array index."""
        closing = b"}" if opening == b"{" else b"]"
        self.consume(opening)
        index = 0
        if self.peek() != closing:
            while True:
                if opening == b"{":
                    self.peek()
                    end = self.string_end(self.pos)
                    key = json.loads(self.data[self.pos:end])
                    self.pos = end
                    self.consume(b":")
                    yield key
                else:
                    yield index
                    index += 1
                if self.peek() == closing:
                    break
                self.consume(b",")
        self.consume(closing)

    def sections(self):
        for name in self.members(b"{"):
            kind = self.peek()
            if kind in (b"[", b"{"):
                yield (name, None), kind
                for key in self.members(kind):
                    yield (name, key), self.span()
            else:
                yield (name, None), self.span()
        self.consume(b"")


class DiagnosticStream(JsonFile):
    """Read the diagnostic array in order, keeping at most one large message in memory."""

    def __init__(self, stream, block_size=64 * 1024):
        self.stream = stream
        self.block_size = block_size
        super().__init__(stream.read(block_size))

    def peek(self):
        while not (token := super().peek()):
            self.data = self.stream.read(self.block_size)
            self.pos = 0
            if not self.data:
                break
        return token

    def message(self):
        if self.peek() != b"{":
            raise ValueError("expected a diagnostic object")
        start = self.pos
        while True:
            try:
                span = self.span()
            except IncompleteValue:
                # Double the window for a long source snippet. Repeated scans of
                # its prefix then cost at most one extra scan of the message.
                prefix = self.data[start:]
                more = self.stream.read(max(self.block_size, len(prefix)))
                if not more:
                    raise
                self.data = prefix + more
                self.pos = start = 0
            else:
                return artifact_json(self.data[span])

    def messages(self):
        if self.peek():
            for _ in self.members(b"["):
                yield self.message()
            self.consume(b"")


@contextmanager
def open_json(path):
    with path.open("rb") as stream:
        if not os.fstat(stream.fileno()).st_size:
            yield JsonFile(b"")
        else:
            with mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as data:
                yield JsonFile(data)


class DataflowDifference(ValueError):
    """Two profiler reports describe different programs or physical graphs."""


def dataflow_counts(path, *, stream_ids=None):
    operations = Counter()
    nested = missing_ids = 0
    names = set()
    found_mir = False
    with open_json(path) as report:
        for (section, name), span in report.sections():
            if section != "mir":
                continue
            if name is None:
                if found_mir or span != b"{":
                    raise ValueError(f"{path}: expected one MIR object")
                found_mir = True
                continue
            if name in names:
                raise ValueError(f"{path}: duplicate MIR entry {name}")
            names.add(name)
            pending = [artifact_json(report.data[span])]
            while pending:
                entry = pending.pop()
                operation = entry["operation"]
                if operation == "nested":
                    nested += 1
                    pending.extend(value for key, value in entry.items() if key not in ("operation", "outputs"))
                else:
                    operations[operation] += 1
                    stream_id = entry.get("persistent_id")
                    if not stream_id:
                        missing_ids += 1
                    elif stream_ids is not None:
                        stream_ids[operation, stream_id] += 1
    if not found_mir:
        raise ValueError(f"{path}: missing MIR section")
    return {"operators": sum(operations.values()), "operations": dict(sorted(operations.items())),
            "operators_without_persistent_id": missing_ids, "nested_circuits": nested}


def compare_dataflow(expected, actual):
    with open_json(expected) as left, open_json(actual) as right:
        offsets = {}
        for key, span in left.sections():
            if key in offsets:
                raise ValueError(f"{expected}: duplicate dataflow entry {key}")
            offsets[key] = span
        for key, span in right.sections():
            original = offsets.pop(key, None)
            if isinstance(span, slice) and isinstance(original, slice):
                if artifact_json(left.data[original]) == artifact_json(right.data[span]):
                    continue
            elif span == original:
                continue
            raise DataflowDifference(f"{actual}: dataflow entry {key} differs from {expected}")
        if offsets:
            raise DataflowDifference(f"{actual}: missing dataflow entry {next(iter(offsets))}")


def compare_diagnostics(expected, actual, normalize):
    with expected.open("rb") as reference, actual.open("rb") as candidate:
        left = DiagnosticStream(reference).messages()
        right = DiagnosticStream(candidate).messages()
        exact = normalized = True
        missing = object()
        for index, (a, b) in enumerate(zip_longest(left, right, fillvalue=missing)):
            exact = exact and a == b
            normalized = normalized and a is not missing and normalize(a) == b
            if not (exact or normalized):
                raise ValueError(f"{actual}: diagnostic {index} differs from {expected}")
