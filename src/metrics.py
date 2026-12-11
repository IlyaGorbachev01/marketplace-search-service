"""Prometheus-совместимые метрики Search Service."""

from collections import defaultdict
from dataclasses import dataclass
from threading import Lock
from typing import Sequence


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _format_value(value: float) -> str:
    number = float(value)
    if number.is_integer():
        return str(int(number))
    return repr(number)


class Counter:
    kind = "counter"

    def __init__(
        self,
        name: str,
        help_text: str,
        labelnames: Sequence[str] = (),
    ) -> None:
        self.name = name
        self.help = help_text
        self.labelnames = tuple(labelnames)
        self._values: dict[tuple[str, ...], float] = defaultdict(float)
        self._lock = Lock()

    def inc(self, amount: float = 1.0, **labels: str) -> None:
        key = self._label_key(labels)
        with self._lock:
            self._values[key] += amount

    def value(self, **labels: str) -> float:
        return self._values.get(self._label_key(labels), 0.0)

    def render(self) -> list[str]:
        lines = [
            f"# HELP {self.name} {self.help}",
            f"# TYPE {self.name} {self.kind}",
        ]
        with self._lock:
            items = sorted(self._values.items())
        for key, value in items:
            label_text = ",".join(
                f'{name}="{_escape(str(item))}"'
                for name, item in zip(self.labelnames, key, strict=True)
            )
            prefix = f"{{{label_text}}}" if label_text else ""
            lines.append(f"{self.name}{prefix} {_format_value(value)}")
        return lines

    def _label_key(self, labels: dict[str, str]) -> tuple[str, ...]:
        unknown = set(labels) - set(self.labelnames)
        missing = set(self.labelnames) - set(labels)
        if unknown or missing:
            raise ValueError(
                f"{self.name}: unexpected={sorted(unknown)} missing={sorted(missing)}"
            )
        return tuple(str(labels[name]) for name in self.labelnames)


class Registry:
    def __init__(self) -> None:
        self._metrics: list[Counter] = []

    def register(self, metric: Counter) -> None:
        self._metrics.append(metric)

    def render(self) -> str:
        lines: list[str] = []
        for metric in self._metrics:
            lines.extend(metric.render())
        return "\n".join(lines) + "\n"


@dataclass(frozen=True)
class SearchMetrics:
    registry: Registry
    kafka_events: Counter
    kafka_errors: Counter


def build_metrics() -> SearchMetrics:
    registry = Registry()
    metrics = SearchMetrics(
        registry=registry,
        kafka_events=Counter(
            "search_kafka_events_total",
            "Kafka-события Ad, обработанные Search.",
            labelnames=("event", "outcome"),
        ),
        kafka_errors=Counter(
            "search_kafka_errors_total",
            "Ошибки обработки Kafka-событий по местам возникновения.",
            labelnames=("stage",),
        ),
    )
    for metric in (metrics.kafka_events, metrics.kafka_errors):
        registry.register(metric)
    return metrics


metrics = build_metrics()
