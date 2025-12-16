#!/usr/bin/env python3
"""Kafka Stream Processor - Real-time stream processing with transformations."""
import json
import signal
import sys
from dataclasses import dataclass
from typing import Callable, Any
from confluent_kafka import Consumer, Producer, KafkaError

@dataclass
class StreamConfig:
    bootstrap_servers: str = "localhost:9092"
    group_id: str = "stream-processor"
    input_topic: str = "input"
    output_topic: str = "output"
    error_topic: str = "errors"

class StreamProcessor:
    def __init__(self, config: StreamConfig):
        self.config = config
        self.running = True
        self.transformers: list[Callable] = []
        self.filters: list[Callable] = []

        self.consumer = Consumer({
            'bootstrap.servers': config.bootstrap_servers,
            'group.id': config.group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        })

        self.producer = Producer({
            'bootstrap.servers': config.bootstrap_servers
        })

        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, *args):
        print("\nShutting down...")
        self.running = False

    def map(self, func: Callable[[dict], dict]) -> 'StreamProcessor':
        """Add transformation function."""
        self.transformers.append(func)
        return self

    def filter(self, func: Callable[[dict], bool]) -> 'StreamProcessor':
        """Add filter function."""
        self.filters.append(func)
        return self

    def _process_message(self, msg: dict) -> dict | None:
        """Apply all transformations and filters."""
        # Apply filters
        for f in self.filters:
            if not f(msg):
                return None

        # Apply transformations
        result = msg
        for t in self.transformers:
            result = t(result)
        return result

    def _delivery_callback(self, err, msg):
        if err:
            print(f"Delivery failed: {err}")
        else:
            print(f"Delivered to {msg.topic()}[{msg.partition()}]")

    def _send_to_error_topic(self, original: bytes, error: str):
        error_msg = {
            'original': original.decode('utf-8') if original else None,
            'error': str(error)
        }
        self.producer.produce(
            self.config.error_topic,
            json.dumps(error_msg).encode('utf-8')
        )

    def run(self):
        """Start processing messages."""
        self.consumer.subscribe([self.config.input_topic])
        print(f"Processing: {self.config.input_topic} -> {self.config.output_topic}")
        print(f"Transformers: {len(self.transformers)}, Filters: {len(self.filters)}")

        messages_processed = 0
        messages_filtered = 0

        while self.running:
            msg = self.consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Consumer error: {msg.error()}")
                continue

            try:
                data = json.loads(msg.value().decode('utf-8'))
                result = self._process_message(data)

                if result is not None:
                    self.producer.produce(
                        self.config.output_topic,
                        json.dumps(result).encode('utf-8'),
                        callback=self._delivery_callback
                    )
                    messages_processed += 1
                else:
                    messages_filtered += 1

                self.consumer.commit(asynchronous=False)
                self.producer.poll(0)

            except Exception as e:
                print(f"Processing error: {e}")
                self._send_to_error_topic(msg.value(), e)

        print(f"\nProcessed: {messages_processed}, Filtered: {messages_filtered}")
        self.consumer.close()
        self.producer.flush()


def main():
    config = StreamConfig(
        input_topic="orders",
        output_topic="processed-orders",
        error_topic="order-errors"
    )

    processor = StreamProcessor(config)

    # Example pipeline: filter high-value orders, add processing metadata
    processor \
        .filter(lambda x: x.get('amount', 0) > 100) \
        .map(lambda x: {**x, 'processed': True, 'tier': 'premium' if x.get('amount', 0) > 1000 else 'standard'}) \
        .map(lambda x: {**x, 'amount_with_tax': x.get('amount', 0) * 1.1})

    processor.run()


if __name__ == "__main__":
    main()
