import argparse
import datetime
import os
import sys
from typing import Dict, Iterable, List, Tuple

from google.cloud import monitoring_v3

METRIC_TYPE = "pubsub.googleapis.com/topic/send_message_operation_count"
# one_of() 一次放太多值會讓 filter 過長，分批查詢
QUERY_CHUNK_SIZE = 20
DEFAULT_TARGETS: List[str] = [
    "test-internal-gw-topic",
    "test-external-gw-topic",
    "test-metric-topic",
]


def chunked(items: List[str], size: int) -> Iterable[List[str]]:
    for i in range(0, len(items), size):
        yield items[i: i + size]


def load_topics_file(path: str) -> List[str]:
    topics: List[str] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            topics.append(line)
    return topics


# --------------------------------------------------------------------------- #
# Cloud Monitoring 查詢
# --------------------------------------------------------------------------- #
def count_by_topic(
        client: monitoring_v3.MetricServiceClient,
        project_id: str,
        topic_ids: List[str],
        start: datetime.datetime,
        end: datetime.datetime,
) -> Tuple[Dict[str, int], set]:
    """
    回傳 (counts, seen)
      counts: 每個 topic 在窗口內成功發布的訊息數（沒資料的 topic 為 0）
      seen:   有回傳任何 time series 的 topic（用來偵測 topic 名稱打錯 / 完全沒資料）
    """
    # 沒有流量的 topic 不會回傳 series，所以一定要先初始化成 0
    counts: Dict[str, int] = {t: 0 for t in topic_ids}
    seen: set = set()

    interval = monitoring_v3.TimeInterval(
        start_time={"seconds": int(start.timestamp())},
        end_time={"seconds": int(end.timestamp())},
    )
    aggregation = monitoring_v3.Aggregation(
        alignment_period={"seconds": 60},
        per_series_aligner=monitoring_v3.Aggregation.Aligner.ALIGN_DELTA,
        cross_series_reducer=monitoring_v3.Aggregation.Reducer.REDUCE_SUM,
        group_by_fields=["resource.labels.topic_id"],  # 依 topic 分組，不要全部加總
    )

    for batch in chunked(topic_ids, QUERY_CHUNK_SIZE):
        ids = ", ".join(f'"{t}"' for t in batch)
        metric_filter = (
            f'resource.type="pubsub_topic" '
            f'AND metric.type="{METRIC_TYPE}" '
            f'AND metric.labels.response_code="success" '
            f'AND resource.labels.topic_id=one_of({ids})'
        )
        results = client.list_time_series(
            request={
                "name": f"projects/{project_id}",
                "filter": metric_filter,
                "interval": interval,
                "aggregation": aggregation,
                "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
            }
        )
        for series in results:
            tid = series.resource.labels.get("topic_id", "")
            if tid not in counts:
                continue
            seen.add(tid)
            counts[tid] += sum(int(p.value.int64_value or 0) for p in series.points)

    return counts, seen


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Check upstream vs multiple downstream Pub/Sub topic flow."
    )
    p.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID"),
        help="GCP project ID（或設定環境變數 GCP_PROJECT_ID）",
    )
    p.add_argument("--upstream-topic", required=True, help="上游 / topic ID")
    p.add_argument(
        "--target-topic",
        action="append",
        default=[],
        help="下游 topic ID，可重複指定",
    )
    p.add_argument("--window-minutes", type=int, default=10, help="檢查窗口長度（分鐘）")
    p.add_argument(
        "--lag-minutes",
        type=int,
        default=3,
        help="窗口結束時間往前推幾分鐘，避開指標寫入延遲",
    )
    p.add_argument(
        "--min-upstream",
        type=int,
        default=1,
        help="上游至少要有幾筆才進行判斷，避免低流量誤報",
    )
    p.add_argument(
        "--json",
        action="store_true",
        help="額外輸出一行 JSON 結果，方便收進 log 系統",
    )
    return p.parse_args()


def main() -> int:
    args = parse_args()

    if not args.project_id:
        print("[ERROR] 未指定 --project-id，也沒有設定 GCP_PROJECT_ID", file=sys.stderr)
        return 1

    targets: List[str] = DEFAULT_TARGETS
    targets.extend(args.target_topic)
    targets = list(set(targets))

    if not targets:
        print(
            "[ERROR] 沒有任何下游 topic，請用 --target-topic 指定",
            file=sys.stderr,
        )
        return 1
    if args.upstream_topic in targets:
        print(
            f"[ERROR] 上游 topic {args.upstream_topic} 不應出現在下游清單中",
            file=sys.stderr,
        )
        return 1

    now = datetime.datetime.now(datetime.timezone.utc)
    end = now - datetime.timedelta(minutes=args.lag_minutes)
    start = end - datetime.timedelta(minutes=args.window_minutes)
    window_str = f"{start:%Y-%m-%d %H:%M}~{end:%H:%M} UTC"

    client = monitoring_v3.MetricServiceClient()
    try:
        up_counts, up_seen = count_by_topic(
            client, args.project_id, [args.upstream_topic], start, end
        )
        dn_counts, dn_seen = count_by_topic(
            client, args.project_id, targets, start, end
        )
    except Exception as e:
        msg = f"[ERROR] 查詢 Cloud Monitoring 失敗：{e}"
        print(msg, file=sys.stderr)
        return 1

    upstream_count = up_counts[args.upstream_topic]
    total = sum(dn_counts.values())
    zero_topics = [t for t in targets if dn_counts[t] == 0]

    # 完全沒有 series：可能 topic 名稱打錯，或真的長時間沒有任何發布
    if args.upstream_topic not in up_seen:
        print(
            f"[NOTICE] 上游 {args.upstream_topic} 在窗口內沒有任何指標資料（確認 topic 名稱是否正確）",
            file=sys.stderr,
        )
    no_series = [t for t in targets if t not in dn_seen]

    detail = "\n".join(f"  - {t}: {dn_counts[t]}" for t in targets)

    if upstream_count >= args.min_upstream and total == 0:
        level, exit_code = "CRITICAL", 2
        msg = (
            f"[CRITICAL: ALL_STALLED] {window_str}\n"
            f"上游 {args.upstream_topic} 有 {upstream_count} 筆，但全部 {len(targets)} 個下游皆為 0。\n"
            f"請檢查 Python 路由中間層是否停擺。"
        )
    elif upstream_count >= args.min_upstream and zero_topics:
        level, exit_code = "WARN", 3
        msg = (
                f"[WARN: PARTIAL_UNMATCHED] {window_str}\n"
                f"上游 {args.upstream_topic} 有 {upstream_count} 筆，下游合計 {total} 筆，"
                f"其中 {len(zero_topics)}/{len(targets)} 個為 0：\n"
                + "\n".join(f"  - {t}" for t in zero_topics)
                + "\n請檢查對應的分流條件。"
        )
    else:
        level, exit_code = "OK", 0
        msg = (
            f"[OK] {window_str} | upstream({args.upstream_topic})={upstream_count} | "
            f"downstream_total={total}\n{detail}"
        )

    print(msg)

    if no_series:
        print(
            "[NOTICE] 以下下游在窗口內沒有任何指標資料（確認 topic 名稱是否正確）："
            + ", ".join(no_series),
            file=sys.stderr,
        )

    return exit_code


if __name__ == "__main__":
    main()
