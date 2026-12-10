"""Creates the topics, once. Safe to run again."""
import sys
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .common import BROKER, COUNTS, EVENTS, GAME, PARTITIONS, TRUTH, VOTES


def main():
    admin = AdminClient({"bootstrap.servers": BROKER})
    for _ in range(60):
        try:
            admin.list_topics(timeout=3)
            break
        except KafkaException:
            time.sleep(1)
    else:
        sys.exit("setup: the broker did not answer within a minute")
    wanted = [
        NewTopic(VOTES, PARTITIONS, 1),
        # Compacted: only the newest count of each key is needed to rebuild a counter's memory.
        NewTopic(COUNTS, PARTITIONS, 1, config={"cleanup.policy": "compact", "segment.ms": "60000", "min.cleanable.dirty.ratio": "0.2"}),
        NewTopic(TRUTH, 1, 1),
        NewTopic(GAME, 1, 1),
        NewTopic(EVENTS, 1, 1),
    ]
    for name, future in admin.create_topics(wanted).items():
        try:
            future.result()
            print(f"setup: created {name}")
        except KafkaException as error:
            if "TOPIC_ALREADY_EXISTS" not in str(error):
                raise
            print(f"setup: {name} is there already")


if __name__ == "__main__":
    main()
