"""Replay the guide's examples with the real reader and a local S3 client."""

import json
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

from megfile.lib.s3_prefetch_reader import S3PrefetchReader
from scripts.benchmark.s3_prefetch_reader_test.s3_prefetch import LocalRanges

DOCS = Path(__file__).resolve().parents[1] / "docs"
ANIMATION = DOCS / "prefetch-reader-animation.html"


def _traces() -> list[dict]:
    """Return the cache snapshots displayed in the standalone HTML animation."""
    html = ANIMATION.read_text(encoding="utf-8")
    payload = html.split('<script type="application/json" id="traces">', 1)[1]
    return json.loads(payload.split("</script>", 1)[0])


def test_prefetch_reader_links() -> None:
    """Keep links to both standalone pages in the guide only."""
    guide = (DOCS / "prefetch-reader-guide.rst").read_text(encoding="utf-8")
    report = DOCS / "prefetch-reader-benchmark.html"
    for page in (ANIMATION, report):
        assert f"<./{page.name}>" in guide
        html = page.read_text(encoding="utf-8")
        assert not re.search(r"<a\b|\bhref\s*=", html, re.IGNORECASE)


def test_guide_embeds_each_example_once() -> None:
    """Keep the guide's individual players in sync with the standalone page."""
    guide = (DOCS / "prefetch-reader-guide.rst").read_text(encoding="utf-8")
    scenes = re.findall(rf"{re.escape(ANIMATION.name)}\?scene=([\w-]+)", guide)
    traces = _traces()
    assert scenes == [trace["id"] for trace in traces]
    assert len(set(scenes)) == len(traces)
    for trace in traces:
        assert 0 <= trace["preview"] < len(trace["steps"])


@pytest.mark.parametrize("trace", _traces(), ids=lambda trace: trace["name"])
def test_animation_trace(
    trace: dict, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify each frame using one byte per illustrated MiB.

    :param trace: Reader settings and operations for one animation scene.
    :param tmp_path: Temporary directory for the local object.
    :param monkeypatch: Request the first block on open for every example.
    """
    data = bytes(range(96))
    (tmp_path / "sample").write_bytes(data)
    client = Mock(wraps=LocalRanges(tmp_path))
    monkeypatch.setattr("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    cache = set()
    with S3PrefetchReader(
        "bucket", "sample", s3_client=client, block_size=8, max_buffer_size=40
    ) as reader:
        for step in trace["steps"]:
            start = reader.tell()
            if "seek" in step:
                reader.seek(step["seek"])
            if "read" in step:
                size = step["read"]
                assert reader.read(size) == data[start : start + size]
            assert reader.tell() == step.get("seek", start + step.get("read", 0))
            assert reader._block_forward == step["ahead"]

            # The next frame begins only after this step's prefetches settle.
            for future in list(reader._futures.values()):
                future.result(timeout=5)
            blocks = set(reader._cached_blocks)
            assert blocks == set(step["cache"])
            expected = [f"bytes={8 * i}-{8 * i + 7}" for i in blocks - cache]
            for length in step.get("direct", []):
                expected.append(f"bytes={start}-{start + length - 1}")
                start += length
            requests = [
                call.kwargs["Range"] for call in client.get_object.call_args_list
            ]
            assert sorted(requests) == sorted(expected)
            client.reset_mock()
            cache = blocks
