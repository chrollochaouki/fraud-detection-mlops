import argparse
import json
import time

from confluent_kafka import Producer

from generator import generate_transactions

TOPIC = "transactions"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=2000)        # how many transactions
    parser.add_argument("--seed", type=int, default=123)
    parser.add_argument("--drift", action="store_true")       # send drifted data
    parser.add_argument("--rate", type=float, default=20)     # transactions per second
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": "localhost:9092"})
    df = generate_transactions(args.n, seed=args.seed, drift=args.drift)

    for row in df.to_dict(orient="records"):                  # one dict per transaction
        producer.produce(TOPIC, value=json.dumps(row))
        producer.poll(0)                                       # let Kafka process deliveries
        time.sleep(1 / args.rate)

    producer.flush()                                           # wait until everything is sent
    print(f"Sent {len(df)} transactions to '{TOPIC}' (drift={args.drift})")


if __name__ == "__main__":
    main()