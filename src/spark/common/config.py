import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from lake.config import LakeConfig, lake_enabled
from messaging.config import SNAPSHOTS_TOPIC, KafkaConfig, validate_snapshot_topic
from processing.rules import DEFAULT_RULES
from search.config import SearchConfig, boolean

SPARK_VERSION = "4.0.2"
SCALA_BINARY_VERSION = "2.13"
KAFKA_CONNECTOR = f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_BINARY_VERSION}:{SPARK_VERSION}"


def duration_ms(value: str) -> int:
    match = re.fullmatch(r"([1-9]\d*) (milliseconds?|seconds?|minutes?|hours?)", value)
    if match is None:
        raise ValueError(
            "Duration must be a positive integer and milliseconds/seconds/minutes/hours"
        )
    units = {"millisecond": 1, "second": 1000, "minute": 60_000, "hour": 3_600_000}
    return int(match[1]) * units[match[2].removesuffix("s")]


def validate_offsets(value: str, topic: str = SNAPSHOTS_TOPIC) -> None:
    if value in {"earliest", "latest"}:
        return
    try:
        offsets = json.loads(value)
        if not isinstance(offsets, dict) or set(offsets) != {topic}:
            raise ValueError
        partitions = offsets[topic]
        if not isinstance(partitions, dict) or not partitions:
            raise ValueError
        for partition, offset in partitions.items():
            if not partition.isdigit() or type(offset) is not int or offset < 0:
                raise ValueError
    except (ValueError, TypeError) as error:
        raise ValueError(
            "SPARK_STARTING_OFFSETS must be earliest, latest, or explicit nonnegative "
            f"{topic} partition offsets"
        ) from error


@dataclass(frozen=True, slots=True)
class SparkConfig:
    master: str = "local[*]"
    app_name: str = "ConfigStreamStreaming"
    bootstrap_servers: str = "localhost:9092"
    checkpoint_dir: Path = Path(".cache/spark-checkpoints/config-snapshots-v9")
    runtime_dir: Path = Path(".cache/spark")
    starting_offsets: str = "latest"
    trigger_seconds: int = 2
    max_offsets_per_trigger: int = 10_000
    console_rows: int = 20
    watermark_delay: str = "10 minutes"
    state_timeout: str = "30 minutes"
    max_versions_per_asset: int = 32
    rules_file: Path = DEFAULT_RULES
    lake: LakeConfig | None = None
    search: SearchConfig | None = None
    driver_memory: str = "1g"
    shuffle_partitions: int = 2
    batch_shuffle_partitions: int = 8
    snapshots_topic: str = SNAPSHOTS_TOPIC

    def __post_init__(self) -> None:
        for value in (self.shuffle_partitions, self.batch_shuffle_partitions):
            if type(value) is not int or not 1 <= value <= 1024:
                raise ValueError("Spark shuffle partition bound must be 1..1024")
        memory = re.fullmatch(r"([1-9]\d*)([mg])", self.driver_memory)
        if memory is None or not 512 <= int(memory[1]) * (1024 if memory[2] == "g" else 1) <= 8192:
            raise ValueError("SPARK_DRIVER_MEMORY must be between 512m and 8g")
        if self.search is not None and self.lake is None:
            raise ValueError("Live search requires the authoritative lake sink to be enabled")
        if not re.fullmatch(r"local(?:\[(?:\*|[1-9]\d*)\])?", self.master):
            raise ValueError("SPARK_MASTER must use local mode, for example local[*] or local[2]")
        if not self.app_name.strip() or not self.bootstrap_servers.strip():
            raise ValueError("Spark app name and Kafka bootstrap servers must not be empty")
        for value in (self.trigger_seconds, self.max_offsets_per_trigger, self.console_rows):
            if type(value) is not int or value <= 0:
                raise ValueError(
                    "Spark trigger seconds, offset limit, and console rows must be positive"
                )
        validate_snapshot_topic(self.snapshots_topic)
        validate_offsets(self.starting_offsets, self.snapshots_topic)
        duration_ms(self.watermark_delay)
        duration_ms(self.state_timeout)
        if type(self.max_versions_per_asset) is not int or self.max_versions_per_asset < 2:
            raise ValueError("SPARK_MAX_VERSIONS_PER_ASSET must be an integer >= 2")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "SparkConfig":
        values = os.environ if environ is None else environ
        enabled = lake_enabled(values)
        return cls(
            master=values.get("SPARK_MASTER", "local[*]"),
            driver_memory=values.get("SPARK_DRIVER_MEMORY", "1g"),
            shuffle_partitions=int(values.get("SPARK_SHUFFLE_PARTITIONS", "2")),
            batch_shuffle_partitions=int(values.get("SPARK_BATCH_SHUFFLE_PARTITIONS", "8")),
            app_name=values.get("SPARK_APP_NAME", "ConfigStreamStreaming"),
            bootstrap_servers=values.get(
                "KAFKA_BOOTSTRAP_SERVERS", KafkaConfig().bootstrap_servers
            ),
            checkpoint_dir=Path(
                values.get(
                    "SPARK_CHECKPOINT_DIR",
                    ".cache/spark-checkpoints/config-snapshots-v9",
                )
            ),
            runtime_dir=Path(values.get("SPARK_RUNTIME_DIR", ".cache/spark")),
            starting_offsets=values.get("SPARK_STARTING_OFFSETS", "latest"),
            snapshots_topic=values.get("KAFKA_SNAPSHOTS_TOPIC", SNAPSHOTS_TOPIC),
            trigger_seconds=int(values.get("SPARK_TRIGGER_SECONDS", "2")),
            max_offsets_per_trigger=int(values.get("SPARK_MAX_OFFSETS_PER_TRIGGER", "10000")),
            console_rows=int(values.get("SPARK_CONSOLE_ROWS", "20")),
            watermark_delay=values.get("SPARK_WATERMARK_DELAY", "10 minutes"),
            state_timeout=values.get("SPARK_STATE_TIMEOUT", "30 minutes"),
            max_versions_per_asset=int(values.get("SPARK_MAX_VERSIONS_PER_ASSET", "32")),
            rules_file=Path(values.get("CONFIGSTREAM_RULES_FILE", DEFAULT_RULES)),
            lake=LakeConfig.from_env(values) if enabled else None,
            search=SearchConfig.from_env(values)
            if boolean(values, "CONFIGSTREAM_SEARCH_ENABLED")
            else None,
        )
