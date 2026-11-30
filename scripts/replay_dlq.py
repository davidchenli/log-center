import argparse
import os
import time
from google.cloud import pubsub_v1


def sanitize_attributes(raw_attrs: dict | None) -> dict[str, str]:
    attrs: dict[str, str] = {}
    if raw_attrs:
        for k, v in raw_attrs.items():
            if v is not None:
                attrs[str(k)] = str(v)
    attrs["replayed"] = "true"
    attrs["replay_target"] = "main_topic"
    return attrs


def replay_batch(
    subscriber: pubsub_v1.SubscriberClient,
    publisher: pubsub_v1.PublisherClient,
    sub_path: str,
    main_topic_path: str,
    batch_size: int,
    dry_run: bool,
    publish_timeout: float = 30.0,
) -> tuple[int, int, int]:
    response = subscriber.pull(
        request={
            "subscription": sub_path,
            "max_messages": batch_size,
        },
        timeout=30.0,
    )

    received_messages = response.received_messages
    if not received_messages:
        return 0, 0, 0

    if dry_run:
        # 試跑時短暫延長 ack deadline，降低同一輪連續重複拉到同一批的機率
        ack_ids = [rm.ack_id for rm in received_messages if rm.ack_id]
        if ack_ids:
            try:
                subscriber.modify_ack_deadline(
                    request={
                        "subscription": sub_path,
                        "ack_ids": ack_ids,
                        "ack_deadline_seconds": 15,
                    },
                    timeout=10.0,
                )
            except Exception as exc:
                print(f"[DRY-RUN WARN] modify_ack_deadline failed: {exc}")

        for rm in received_messages:
            msg = rm.message
            attrs = sanitize_attributes(dict(msg.attributes) if msg.attributes else None)
            preview = msg.data.decode("utf-8", errors="replace")[:160]
            print(
                f"[DRY-RUN] -> Layer1 msg_id={msg.message_id} "
                f"attrs={attrs} data_preview={preview!r}"
            )
        return len(received_messages), len(received_messages), 0

    pending: list[tuple[str, str, pubsub_v1.publisher.futures.Future]] = []
    failed_count = 0

    for rm in received_messages:
        msg = rm.message
        attrs = sanitize_attributes(dict(msg.attributes) if msg.attributes else None)
        try:
            future = publisher.publish(main_topic_path, data=msg.data, **attrs)
            pending.append((rm.ack_id, msg.message_id, future))
        except Exception as exc:
            failed_count += 1
            print(f"[PUBLISH_INIT_FAILED] dlq_msg_id={msg.message_id} error={exc}")

    replayed_count = 0
    ack_ids_to_ack: list[str] = []

    for ack_id, dlq_msg_id, future in pending:
        try:
            published_id = future.result(timeout=publish_timeout)
            replayed_count += 1
            if ack_id:
                ack_ids_to_ack.append(ack_id)
            print(f"[REPLAYED] dlq_msg_id={dlq_msg_id} -> layer1_msg_id={published_id}")
        except Exception as exc:
            failed_count += 1
            print(f"[FAILED] dlq_msg_id={dlq_msg_id} error={exc}")

    if ack_ids_to_ack:
        subscriber.acknowledge(
            request={
                "subscription": sub_path,
                "ack_ids": ack_ids_to_ack,
            },
            timeout=30.0,
        )

    return len(received_messages), replayed_count, failed_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Replay messages from DLQ subscription back to Layer 1 topic in batches."
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("PROJECT_ID", "gcp-20261001-001"),
    )
    parser.add_argument(
        "--dlq-subscription",
        default=os.environ.get("DLQ_SUBSCRIPTION", ""),
    )
    parser.add_argument(
        "--main-topic",
        default=os.environ.get("MAIN_TOPIC", ""),
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.environ.get("BATCH_SIZE", "50")),
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=int(os.environ.get("MAX_BATCHES", "10")),
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=float(os.environ.get("SLEEP_BETWEEN_BATCHES", "0.5")),
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--dry-run",
        dest="dry_run",
        action="store_true",
        help="Preview messages without publishing or acknowledging",
    )
    mode_group.add_argument(
        "--no-dry-run",
        dest="dry_run",
        action="store_false",
        help="Actually publish to Layer 1 and acknowledge successful messages",
    )
    parser.set_defaults(dry_run=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    subscriber = pubsub_v1.SubscriberClient()
    publisher = pubsub_v1.PublisherClient()

    sub_path = subscriber.subscription_path(args.project_id, args.dlq_subscription)
    main_topic_path = publisher.topic_path(args.project_id, args.layer1_topic)

    total_pulled = 0
    total_replayed = 0
    total_failed = 0

    for batch_idx in range(1, args.max_batches + 1):
        pulled, replayed, failed = replay_batch(
            subscriber=subscriber,
            publisher=publisher,
            sub_path=sub_path,
            main_topic_path=main_topic_path,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
        )
        total_pulled += pulled
        total_replayed += replayed
        total_failed += failed
        print(
            f"Batch {batch_idx} done: pulled={pulled}, replayed={replayed}, failed={failed}"
        )

        if pulled == 0:
            break
        if args.sleep > 0 and batch_idx < args.max_batches:
            time.sleep(args.sleep)

    print(
        f"Finished | total_pulled={total_pulled}, total_replayed={total_replayed}, "
        f"total_failed={total_failed}, dry_run={args.dry_run}"
    )


if __name__ == "__main__":
    main()