import os
import json
import time
from lxml import etree
from confluent_kafka import Producer

# Configure to connect Kafka (default localhost:9092 when running on VS Code)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "dblp-records")

producer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "linger.ms": 20,              # Combine message within 20ms in order to increase throughput
    "batch.size": 65536,          # size batch 64KB
    "compression.type": "lz4",    # data compression
}

producer = Producer(producer_conf)

# main tag of paper in DBLP
TARGET_TAGS = {
    "article",
    "inproceedings",
    "proceedings",
    "book",
    "incollection",
    "phdthesis",
    "mastersthesis",
}

def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Message delivery failed: {err}")

def stream_dblp_to_kafka(xml_path: str, limit: int = None):
    if not os.path.exists(xml_path):
        raise FileNotFoundError(f"Not found XML file in: {xml_path}")

    print(f"Start to read streaming from {xml_path} -> Kafka topic '{TOPIC_NAME}'...")
    start_time = time.time()

    # load_dtd=True và resolve_entities=True 
    context = etree.iterparse(
        xml_path,
        events=("end",),
        load_dtd=True,
        resolve_entities=True,
    )

    count = 0
    for event, elem in context:
        if elem.tag in TARGET_TAGS:
            dblp_key = elem.get("key")
            # Use itertext() to get fully qualified title including <i>, <sub>, <sup> tags
            title = "".join(elem.find("title").itertext()).strip() if elem.find("title") is not None else ""
            year_text = elem.findtext("year", default="").strip()
            year = int(year_text) if year_text.isdigit() else None
            venue = (elem.findtext("journal") or elem.findtext("booktitle") or "").strip()

            authors = []
            for author_elem in elem.findall("author"):
                author_name = "".join(author_elem.itertext()).strip()
                if author_name:
                    authors.append(author_name)

            if dblp_key and title:
                payload = {
                    "dblp_key": dblp_key,
                    "pub_type": elem.tag,
                    "title": title,
                    "year": year,
                    "venue": venue,
                    "authors": authors,
                }

                # Handle Backpressure: if internal queue is full, wait for Kafka to send more
                while True:
                    try:
                        producer.produce(
                            topic=TOPIC_NAME,
                            key=dblp_key.encode("utf-8"),
                            value=json.dumps(payload).encode("utf-8"),
                            on_delivery=delivery_report,
                        )
                        break
                    except BufferError:
                        producer.poll(0.1)

                count += 1
                if count % 5000 == 0:
                    producer.poll(0)
                    print(f"Pushed {count:,} records to Kafka...")

            # Clear the element to free memory and avoid memory leak
            elem.clear()
            while elem.getprevious() is not None:
                del elem.getparent()[0]

            if limit and count >= limit:
                break

    producer.flush()
    elapsed = time.time() - start_time
    print(f"Completed! Pushed {count:,} records in {elapsed:.2f} seconds ({count / max(elapsed, 0.001):,.0f} records/s).")

if __name__ == "__main__":
    # Set limit=50000 to test quickly on first run; change to limit=None to process the entire file
    stream_dblp_to_kafka("data/dblp.xml", limit=50000)