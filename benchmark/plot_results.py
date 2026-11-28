import pandas as pd
import matplotlib.pyplot as plt

# Load benchmark results directly from the CSV output
df = pd.read_csv('benchmark/results.csv')

# Separate and sort data by worker count for Redis-enabled vs. Redis-disabled runs
with_redis = df[df['use_redis'] == True].sort_values('workers')
without_redis = df[df['use_redis'] == False].sort_values('workers')

x = range(len(with_redis))
labels = [f"{w} Consumer{'s' if w > 1 else ''}" for w in with_redis['workers']]
width = 0.35

# Initialize grouped bar chart
fig, ax = plt.subplots(figsize=(8, 4.8))
rects1 = ax.bar(
    [i - width / 2 for i in x],
    with_redis['throughput_rps'],
    width,
    label='With Redis Cache',
    color='#2b5c8f'
)
rects2 = ax.bar(
    [i + width / 2 for i in x],
    without_redis['throughput_rps'],
    width,
    label='Without Redis Cache',
    color='#d95f02'
)

# Configure axis labels, title, legend, and gridlines
ax.set_ylabel('Ingestion Throughput (records/sec)')
ax.set_title('DBLP Pipeline Throughput: Consumer Scaling & Redis Caching Impact')
ax.set_xticks(x)
ax.set_xticklabels(labels)
ax.legend()
ax.grid(axis='y', linestyle='--', alpha=0.6)

# Annotate exact throughput values above each bar
ax.bar_label(rects1, padding=3, fmt='%.0f')
ax.bar_label(rects2, padding=3, fmt='%.0f')

# Save high-resolution figure for the ACM report
plt.tight_layout()
plt.savefig('benchmark/throughput_comparison.png', dpi=300)
print("Successfully generated benchmark/throughput_comparison.png")