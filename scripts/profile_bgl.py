from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

source = Path(sys.argv[1])
labels, levels, components, nodes = Counter(), Counter(), Counter(), Counter()
rows = accepted = invalid = out_of_order = 0
first_ts = last_ts = previous = None

with source.open("rb") as handle:
    for raw_line in handle:
        rows += 1
        try:
            fields = raw_line.decode("utf-8").rstrip("\r\n").split(maxsplit=9)
            if len(fields) != 10:
                raise ValueError("unexpected field count")
            label, epoch, date, node, time, repeat, typ, component, level, content = fields
            ts = int(epoch)
            datetime.fromtimestamp(ts, tz=timezone.utc)
        except (UnicodeError, ValueError, OverflowError, OSError):
            invalid += 1
            continue

        accepted += 1
        labels[label] += 1
        levels[level] += 1
        components[component] += 1
        nodes[node] += 1
        if previous is not None and ts < previous:
            out_of_order += 1
        previous = ts
        first_ts = ts if first_ts is None else min(first_ts, ts)
        last_ts = ts if last_ts is None else max(last_ts, ts)


def utc_string(ts):
    return None if ts is None else datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


alert_count = accepted - labels["-"]
report = {
    "source": str(source),
    "rows": rows,
    "basic_parse_passed": accepted,
    "basic_parse_failed": invalid,
    "non_alert_rows": labels["-"],
    "alert_rows": alert_count,
    "alert_rate": alert_count / accepted if accepted else None,
    "distinct_nodes": len(nodes),
    "earliest_utc": utc_string(first_ts),
    "latest_utc": utc_string(last_ts),
    "out_of_order_steps": out_of_order,
    "label_counts": dict(labels),
    "level_counts": dict(levels),
    "top_components": components.most_common(10),
    "top_nodes": nodes.most_common(10),
}
print(json.dumps(report, indent=2))
