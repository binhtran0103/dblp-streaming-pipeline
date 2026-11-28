import os
import csv
import time
import subprocess
import psycopg2

# PostgreSQL connection configuration
PG_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "user": "dblp_user",
    "password": "dblp_password",
    "dbname": "dblp_db",
}

def reset_environment():
    """Truncate existing PostgreSQL tables and flush Redis cache before each benchmark run."""
    conn = psycopg2.connect(**PG_CONFIG)
    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE publication_authors, publications, authors RESTART IDENTITY CASCADE;")
    conn.commit()
    conn.close()

    subprocess.run(
        ["docker", "exec", "dblp-redis", "redis-cli", "FLUSHALL"],
        check=True,
        stdout=subprocess.DEVNULL,
    )

def get_db_count() -> int:
    """Return the current number of records inserted into the publications table."""
    conn = psycopg2.connect(**PG_CONFIG)
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM publications;")
        count = cur.fetchone()[0]
    conn.close()
    return count

def run_experiment(num_workers: int, use_redis: bool, target_records: int = 50000):
    """Run a single benchmark scenario with a given number of consumers and Redis toggle."""
    print(f"\n--- Running experiment: {num_workers} Consumer(s) | Redis={use_redis} ---")
    reset_environment()

    env = os.environ.copy()
    env["USE_REDIS"] = "true" if use_redis else "false"

    # 1. Spawn N parallel consumer processes
    workers = [
        subprocess.Popen(["python", "consumer/consumer.py"], env=env, stdout=subprocess.DEVNULL)
        for _ in range(num_workers)
    ]
    time.sleep(3)  # Allow consumers to join the Kafka consumer group and rebalance

    # 2. Start timer and run the XML-to-Kafka producer
    start_time = time.time()
    subprocess.run(["python", "producer/producer.py"], check=True, stdout=subprocess.DEVNULL)

    # 3. Poll PostgreSQL until all target records have been ingested
    while True:
        if get_db_count() >= target_records:
            break
        time.sleep(0.2)

    elapsed = time.time() - start_time
    throughput = target_records / elapsed

    # 4. Gracefully terminate all consumer workers
    for w in workers:
        w.terminate()
        w.wait()

    print(f"Completed: {elapsed:.2f}s | Throughput: {throughput:,.0f} records/s")
    return round(elapsed, 2), round(throughput, 2)

if __name__ == "__main__":
    os.makedirs("benchmark", exist_ok=True)
    scenarios = [
        (1, True), (2, True), (4, True),
        (1, False), (2, False), (4, False),
    ]

    with open("benchmark/results.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["workers", "use_redis", "elapsed_sec", "throughput_rps"])

        for workers, use_redis in scenarios:
            elapsed, rps = run_experiment(workers, use_redis, target_records=50000)
            writer.writerow([workers, use_redis, elapsed, rps])

    print("\nAll benchmark results saved to: benchmark/results.csv")