import os
import json
import time
import redis
import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer, KafkaError

# Kafka connection configuration
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "dblp-records")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "dblp-pg-workers")

# Redis connection configuration
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_AUTHOR_KEY = "dblp:authors"

# PostgreSQL connection configuration
PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", 5432)),
    "user": os.getenv("PG_USER", "dblp_user"),
    "password": os.getenv("PG_PASSWORD", "dblp_password"),
    "dbname": os.getenv("PG_DB", "dblp_db"),
}

BATCH_SIZE = 500
USE_REDIS_CACHE = os.getenv("USE_REDIS", "true").lower() == "true"


def get_or_create_authors(cur, r_client, unique_author_names):
    """
    Resolve author names to database IDs using Redis O(1) hash lookup.
    Missing authors are bulk-inserted into PostgreSQL in sorted order to prevent deadlocks.
    """
    if not unique_author_names:
        return {}

    author_list = sorted(unique_author_names)
    author_map = {}
    missing_authors = []

    if USE_REDIS_CACHE:
        cached_ids = r_client.hmget(REDIS_AUTHOR_KEY, author_list)
        for name, cid in zip(author_list, cached_ids):
            if cid is not None:
                author_map[name] = int(cid)
            else:
                missing_authors.append(name)
    else:
        missing_authors = author_list

    if missing_authors:
        # Sort consistently across all parallel consumers to avoid circular lock waits
        missing_authors = sorted(missing_authors)
        insert_query = """
            INSERT INTO authors (name)
            VALUES %s
            ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
            RETURNING name, id;
        """
        execute_values(cur, insert_query, [(name,) for name in missing_authors])
        rows = cur.fetchall()

        new_cache_entries = {}
        for name, aid in rows:
            author_map[name] = aid
            new_cache_entries[name] = aid

        if USE_REDIS_CACHE and new_cache_entries:
            r_client.hset(REDIS_AUTHOR_KEY, mapping=new_cache_entries)

    return author_map


def process_batch(conn, r_client, records):
    """Process a micro-batch of DBLP records and persist into PostgreSQL."""
    if not records:
        return

    with conn.cursor() as cur:
        # 1. Deduplicate and resolve author IDs
        unique_authors = set()
        for rec in records:
            unique_authors.update(rec.get("authors", []))

        author_map = get_or_create_authors(cur, r_client, unique_authors)

        # 2. Bulk upsert publications in consistent key order
        sorted_records = sorted(records, key=lambda r: r["dblp_key"])
        pub_values = [
            (rec["dblp_key"], rec["pub_type"], rec["title"], rec["year"], rec["venue"])
            for rec in sorted_records
        ]
        pub_insert_query = """
            INSERT INTO publications (dblp_key, pub_type, title, year, venue)
            VALUES %s
            ON CONFLICT (dblp_key) DO UPDATE SET title = EXCLUDED.title
            RETURNING dblp_key, id;
        """
        execute_values(cur, pub_insert_query, pub_values)
        pub_id_map = dict(cur.fetchall())

        # 3. Bulk insert many-to-many publication_authors relationships
        rel_values = []
        for rec in sorted_records:
            pub_id = pub_id_map.get(rec["dblp_key"])
            if not pub_id:
                continue
            seen_authors = set()
            for idx, author_name in enumerate(rec.get("authors", []), start=1):
                author_id = author_map.get(author_name)
                if author_id and author_id not in seen_authors:
                    rel_values.append((pub_id, author_id, idx))
                    seen_authors.add(author_id)

        if rel_values:
            rel_insert_query = """
                INSERT INTO publication_authors (publication_id, author_id, author_order)
                VALUES %s
                ON CONFLICT (publication_id, author_id) DO NOTHING;
            """
            execute_values(cur, rel_insert_query, rel_values)

    conn.commit()


def run_consumer():
    """Consume messages from Kafka in micro-batches with manual offset commits."""
    consumer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([TOPIC_NAME])

    r_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    conn = psycopg2.connect(**PG_CONFIG)

    print(f"Consumer started (Group: {GROUP_ID} | Redis Cache: {USE_REDIS_CACHE})...")
    total_processed = 0
    start_time = time.time()

    try:
        while True:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            if not messages:
                continue

            batch_records = []
            for msg in messages:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[Kafka Error] {msg.error()}")
                    continue
                batch_records.append(json.loads(msg.value().decode("utf-8")))

            if batch_records:
                process_batch(conn, r_client, batch_records)
                consumer.commit(message=messages[-1])

                total_processed += len(batch_records)
                elapsed = time.time() - start_time
                if elapsed > 0:
                    rate = total_processed / elapsed
                    print(
                        f"Processed {total_processed} records "
                        f"({len(batch_records)} in last batch, {rate:.1f} records/sec)",
                        flush=True,
                    )

    except KeyboardInterrupt:
        print("\nConsumer shutting down...")
    finally:
        conn.close()
        consumer.close()


if __name__ == "__main__":
    run_consumer()
