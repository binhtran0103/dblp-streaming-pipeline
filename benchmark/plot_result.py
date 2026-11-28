import matplotlib.pyplot as plt  # type: ignore[import-not-found]

def generate_charts():
    # Example data (replace with actual metrics from your tests)
    workers = ["1 Consumer", "2 Consumers", "4 Consumers"]
    throughput_with_redis = [4200, 7900, 14500]      # records/second
    throughput_without_redis = [2600, 4400, 7100]    # records/second

    x = range(len(workers))
    width = 0.35

    fig, ax = plt.subplots(figsize=(8, 5))
    rects1 = ax.bar([i - width/2 for i in x], throughput_with_redis, width, label="With Redis Cache", color="#2b5c8f")
    rects2 = ax.bar([i + width/2 for i in x], throughput_without_redis, width, label="Without Redis Cache", color="#d95f02")

    ax.set_ylabel("Ingestion Throughput (records/sec)")
    ax.set_title("DBLP Pipeline Throughput: Consumer Scaling & Redis Caching Impact")
    ax.set_xticks(x)
    ax.set_xticklabels(workers)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.6)

    ax.bar_label(rects1, padding=3, fmt="%d")
    ax.bar_label(rects2, padding=3, fmt="%d")

    plt.tight_layout()
    plt.savefig("benchmark/throughput_comparison.png", dpi=300)
    print("Generated chart at: benchmark/throughput_comparison.png")

if __name__ == "__main__":
    generate_charts()