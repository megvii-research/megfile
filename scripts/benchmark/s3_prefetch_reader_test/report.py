"""Render the offline prefetch reader comparison from paired JSON Lines trials."""

import argparse
import json
import math
import re
from collections.abc import Iterable
from datetime import date
from pathlib import Path
from statistics import median

from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import WORKLOADS
from scripts.benchmark.s3_prefetch_reader_test.s3_prefetch import METRICS

REPORT = Path(__file__).resolve().parents[3] / "docs" / "prefetch-reader-benchmark.html"
VERSIONS = ("5.1", "6.0")


def summarize(trials: Iterable[dict]) -> list[dict]:
    """Validate the three pairs per case and take independent metric medians.

    :param trials: Verified trial records from the benchmark runner.
    :returns: One row per workload with values in baseline and candidate order.
    :raises ValueError: For invalid, duplicate, missing or inconsistent trials.
    """
    samples = {}
    for trial in trials:
        name, label, iteration = trial["workload"], trial["label"], trial["iteration"]
        key = name, label, iteration
        if (
            trial["type"] != "trial"
            or name not in WORKLOADS
            or label not in VERSIONS
            or iteration not in (1, 2, 3)
            or key in samples
            or not re.fullmatch("[0-9a-f]{64}", trial["sha256"])
            or any(not math.isfinite(trial[m]) or trial[m] <= 0 for m in METRICS)
        ):
            raise ValueError(f"invalid or duplicate trial: {key}")
        samples[key] = trial

    rows = []
    for name in WORKLOADS:
        values: dict[str, list[float]] = {metric: [] for metric in METRICS}
        digests = set()
        for version in VERSIONS:
            try:
                runs = [samples[name, version, i] for i in (1, 2, 3)]
            except KeyError as exc:
                raise ValueError(f"missing trial: {exc}") from exc
            digests.update(run["sha256"] for run in runs)
            for metric in METRICS:
                values[metric].append(median(run[metric] for run in runs))
        if len(digests) != 1:
            raise ValueError(f"digest mismatch: {name}")
        rows.append({"workload": name, **values})
    return rows


def render_report(trials: Path, output: Path, revision: str, measured: date) -> None:
    """Replace the embedded data in the self-contained HTML report.

    :param trials: Raw paired JSON Lines records.
    :param output: Destination HTML, which may be the bundled report itself.
    :param revision: Candidate Git commit.
    :param measured: Measurement date.
    """
    with trials.open(encoding="utf-8") as stream:
        rows = summarize(json.loads(line) for line in stream if line.strip())
    if not re.fullmatch("[0-9a-f]{7,40}", revision):
        raise ValueError("expected a candidate commit hash")
    data = {"date": measured.isoformat(), "revision": revision, "rows": rows}
    template = REPORT.read_text(encoding="utf-8")
    start = template.index('<script type="application/json" id="measurements">')
    start = template.index("\n", start) + 1
    end = template.index("</script>", start)
    output.write_text(
        template[:start] + json.dumps(data, indent=2) + "\n" + template[end:],
        encoding="utf-8",
    )


def main() -> None:
    """Generate an HTML report from a complete pair of reader runs."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trials", type=Path)
    parser.add_argument("--output", type=Path, default=REPORT)
    parser.add_argument("--revision", required=True, help="candidate commit")
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()
    render_report(args.trials, args.output, args.revision, args.date)


if __name__ == "__main__":
    main()
