from collections.abc import Callable
from dataclasses import dataclass
import re
from typing import Any

from common.config import Settings

PLATFORMS = ("bbin", "bbgp", "xc", "midori")
ENVS = ("dev", "qa", "staging", "prod")

Payload = dict[str, Any]
Matcher = Callable[[Payload], bool]
TopicResolverFn = Callable[[Payload, "TopicResolver"], str | None]


def _build_all_kafka_secret_re(
    platforms: tuple[str, ...] = PLATFORMS,
    envs: tuple[str, ...] = ENVS,
    extra_patterns: tuple[str, ...] = (),
) -> re.Pattern[str]:
    p_group = "|".join(re.escape(p) for p in platforms)
    e_group = "|".join(re.escape(e) for e in envs)
    branches = [
        "kafka-.*",
        f".*-({p_group})-({e_group})",
        *extra_patterns,
    ]
    joined = "|".join(branches)
    return re.compile(rf".*/namespaces/kafka/secrets/({joined})$")


@dataclass(frozen=True)
class RouterRule:
    name: str
    matcher: Matcher
    resolve_topic: TopicResolverFn
    metric_key: str | None = "matched"


class TopicResolver:
    _SEVERITY_RANK = {
        "DEFAULT": 0,
        "DEBUG": 100,
        "INFO": 200,
        "NOTICE": 300,
        "WARNING": 400,
        "ERROR": 500,
        "CRITICAL": 600,
        "ALERT": 700,
        "EMERGENCY": 800,
    }
    _KAFKA_METHOD_RE = re.compile(r"^io\.k8s\.core\.v1\.secrets\.(update|patch|delete)$")

    def __init__(
        self,
        settings: Settings | None = None,
        rules: list[RouterRule] | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.dlq_topic = f"{self.settings.env}-dlq"
        self.alert_topic = f"{self.settings.env}-alert-msg"
        self.topic_dict = {
            "internal_http_lb_rule": f"{self.settings.env}-internal-gw-topic",
            "http_load_balancer": f"{self.settings.env}-external-gw-topic",
        }
        self._kafka_secret_re = _build_all_kafka_secret_re()
        self.rules: list[RouterRule] = list(rules) if rules is not None else []

    def register_rule(self, rule: RouterRule, index: int | None = None) -> None:
        """註冊新規則；指定 index 可插入特定優先級。"""
        if index is None:
            self.rules.append(rule)
        else:
            self.rules.insert(index, rule)

    def _severity_at_least(self, payload: Payload, min_severity: str) -> bool:
        sev = str(payload.get("severity") or "DEFAULT").upper()
        return self._SEVERITY_RANK.get(sev, 0) >= self._SEVERITY_RANK[min_severity]

    def match_gateway_url_map(self, payload: Payload) -> bool:
        labels = (payload.get("resource") or {}).get("labels") or {}
        url_map_name = str(labels.get("url_map_name", "")).lower()
        return url_map_name.startswith("gkegw1-")

    def resolve_gateway_topic(self, payload: Payload) -> str | None:
        resource_type = (payload.get("resource") or {}).get("type", "")
        return self.topic_dict.get(resource_type)

    def match_alert_log_router(self, payload: Payload) -> bool:
        resource = payload.get("resource") or {}
        resource_type = resource.get("type")
        labels = resource.get("labels") or {}
        proto_payload = payload.get("protoPayload") or {}
        json_payload = payload.get("jsonPayload") or {}
        text_payload = str(payload.get("textPayload") or "")
        log_name = str(payload.get("logName") or "")

        # 1. Kafka secret change
        if (
            proto_payload.get("serviceName") == "k8s.io"
            and self._KAFKA_METHOD_RE.match(str(proto_payload.get("methodName") or ""))
            and self._kafka_secret_re.match(str(proto_payload.get("resourceName") or ""))
        ):
            return True

        # 2. GKE nodepool upgrade event
        if (
            isinstance(json_payload, dict)
            and json_payload.get("@type") == "type.googleapis.com/google.container.v1beta1.UpgradeEvent"
            and bool(labels.get("nodepool_name"))
        ):
            return True

        # 3. GCE IGM activity
        if (
            resource_type == "gce_instance_group_manager"
            and "logs/cloudaudit.googleapis.com%2Factivity" in log_name
            and str(proto_payload.get("methodName") or "") in {
                "v1.compute.instanceGroupManagers.createInstances",
                "v1.compute.instanceGroupManagers.deleteInstances",
                "v1.compute.instanceGroupManagers.resize",
            }
        ):
            return True

        # 4. GCE host error
        if (
            resource_type == "gce_instance"
            and "cloudaudit.googleapis.com/system_event" in log_name
            and proto_payload.get("methodName") == "compute.instances.hostError"
        ):
            return True

        # 5. K8s CronJob / Job warning+
        if (
            resource_type == "k8s_cluster"
            and isinstance(json_payload, dict)
            and (json_payload.get("involvedObject") or {}).get("kind") == "Job"
            and self._severity_at_least(payload, "WARNING")
        ):
            return True

        # 6. GCE / GKE node OOM killer
        json_msg = str(json_payload.get("message") or "") if isinstance(json_payload, dict) else ""
        if resource_type == "gce_instance" and ("Out of memory" in json_msg or "Out of memory" in text_payload):
            return True

        # 7. GKE kubelet error+
        if resource_type == "k8s_node" and "/kubelet" in log_name and self._severity_at_least(payload, "ERROR"):
            return True

        # 8. GKE kube-dns error+
        if (
            resource_type == "k8s_container"
            and labels.get("namespace_name") == "kube-system"
            and labels.get("container_name") == "kubedns"
            and self._severity_at_least(payload, "ERROR")
        ):
            return True

        return False

    def resolve_target_topic(self, stats, payload: Payload) -> str:
        for rule in self.rules:
            if rule.matcher(payload):
                topic = rule.resolve_topic(payload, self)
                if topic is not None:
                    if rule.metric_key and stats is not None:
                        stats.inc(rule.metric_key)
                    return topic
        if stats is not None:
            stats.inc("dlq")
        return self.dlq_topic


def build_resolver(
    settings: Settings | None = None,
) -> TopicResolver:
    resolver = TopicResolver(settings=settings)
    resolver.register_rule(
        RouterRule(
            name="gkegw1_url_map",
            matcher=resolver.match_gateway_url_map,
            resolve_topic=lambda payload, r: r.resolve_gateway_topic(payload),
            metric_key="matched",
        )
    )
    resolver.register_rule(
        RouterRule(
            name="log_router_events",
            matcher=resolver.match_alert_log_router,
            resolve_topic=lambda payload, r: r.alert_topic,
            metric_key="matched",
        )
    )
    return resolver