import logging

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .config import TOPIC_DLQ, TOPIC_INFO, TOPIC_STATUS, bootstrap


def ensure_topics() -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap()})
    existing = admin.list_topics(timeout=15).topics
    wanted = [NewTopic(name, num_partitions=parts, replication_factor=1)
              for name, parts in ((TOPIC_STATUS, 3), (TOPIC_INFO, 1), (TOPIC_DLQ, 1))
              if name not in existing]
    for future in admin.create_topics(wanted).values() if wanted else []:
        try:
            future.result()
        except KafkaException as error:
            # the broker auto-creates missing topics on first use, so this is not fatal
            if "TOPIC_ALREADY_EXISTS" not in str(error):
                logging.getLogger("kafka").warning("could not create topic: %s", error)
