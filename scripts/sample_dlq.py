import argparse
import json
import os
from google.cloud import pubsub_v1


def format_payload(raw_bytes: bytes, max_chars: int) -> str:
    text = raw_bytes.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(text)
        formatted = json.dumps(parsed, ensure_ascii=False, indent=2)
    except Exception:
        formatted = text
    if len(formatted) > max_chars:
        return formatted[:max_chars] + f"\n... (truncated, total {len(formatted)} chars)"
    return formatted


def sample_messages(
    project_id: str,
    subscription_id: str,
    limit: int,
    ack: bool,
    max_chars: int,
) -> None:
    subscriber = pubsub_v1.SubscriberClient()
    sub_path = subscriber.subscription_path(project_id, subscription_id)

    response = subscriber.pull(
        request={
            "subscription": sub_path,
            "max_messages": limit,
        },
        timeout=30.0,
    )

    received = response.received_messages
    if not received:
        print(f"No messages pulled from {sub_path}")
        return

    print(f"Pulled {len(received)} message(s) from {sub_path} (ack={ack})\n")
    ack_ids: list[str] = []

    for idx, rm in enumerate(received, start=1):
        msg = rm.message
        attrs = dict(msg.attributes) if msg.attributes else {}
        delivery_attempt = getattr(rm, "delivery_attempt", None)
        payload_str = format_payload(msg.data, max_chars=max_chars)

        print("=" * 72)
        print(f"[{idx}] message_id      : {msg.message_id}")
        print(f"    publish_time    : {msg.publish_time}")
        print(f"    delivery_attempt: {delivery_attempt}")
        print(f"    ack_id          : {rm.ack_id[:24]}...")
        print(f"    attributes      : {json.dumps(attrs, ensure_ascii=False)}")
        print("    payload         :")
        for line in payload_str.splitlines():
            print(f"      {line}")

        if ack:
            ack_ids.append(rm.ack_id)

    print("=" * 72)

    if ack and ack_ids:
        subscriber.acknowledge(
            request={
                "subscription": sub_path,
                "ack_ids": ack_ids,
            }
        )
        print(f"Acknowledged (removed from DLQ sub) {len(ack_ids)} message(s).")
    elif not ack:
        print("Dry-inspect only (--no-ack): messages remain in subscription for replay or later ack.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Sample messages from a Pub/Sub DLQ subscription.")
    parser.add_argument(
        "--project-id",
        default=os.environ.get("PROJECT_ID", "gcp-20261001-001"),
        help="GCP Project ID",
    )
    parser.add_argument(
        "--subscription",
        default=os.environ.get("DLQ_SUBSCRIPTION", "test-dlq-sub"),
        help="DLQ Subscription ID",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="Number of messages to pull (default: 5)",
    )
    parser.add_argument(
        "--max-chars",
        type=int,
        default=1200,
        help="Max characters to print per payload (default: 1200)",
    )
    parser.add_argument(
        "--ack",
        action="store_true",
        help="Acknowledge pulled messages after inspecting (use to discard poison messages)",
    )
    args = parser.parse_args()

    sample_messages(
        project_id=args.project_id,
        subscription_id=args.subscription,
        limit=args.limit,
        ack=args.ack,
        max_chars=args.max_chars,
    )


if __name__ == "__main__":
    main()