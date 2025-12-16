# Kafka Stream Processor

Lightweight stream processing with functional transformations.

## Quick Start

```bash
pip install -r requirements.txt
python main.py
```

## Usage

```python
processor = StreamProcessor(config)

processor \
    .filter(lambda x: x.get('amount') > 100) \
    .map(lambda x: {**x, 'processed': True}) \
    .map(lambda x: {**x, 'tax': x['amount'] * 0.1})

processor.run()
```

## Features

- Chainable `.map()` and `.filter()` operations
- Dead letter queue for failed messages
- Graceful shutdown handling
- At-least-once delivery

## Config

| Option | Description |
|--------|-------------|
| `input_topic` | Source topic |
| `output_topic` | Destination topic |
| `error_topic` | DLQ for failures |
| `group_id` | Consumer group |
