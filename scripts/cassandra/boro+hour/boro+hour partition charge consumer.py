from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from cassandra import ConsistencyLevel
import time
import matplotlib.pyplot as plt
import matplotlib.colors as mcolors

cluster = Cluster(['cassandra1'], port=9042)
session = cluster.connect()
session.set_keyspace('bdabd')
session.default_consistency_level = ConsistencyLevel.ONE

stmt_partitions = SimpleStatement(
    """
    SELECT DISTINCT pickup_borough_id, idh
    FROM bdabd.trips
    """,
    fetch_size=500
)

start = time.time()
partitions = list(session.execute(stmt_partitions, timeout=220))
t_partitions = time.time() - start
print(f"Discovered {len(partitions)} partitions in {t_partitions:.3f}s")

stmt_scan = SimpleStatement(
    """
    SELECT trip_id
    FROM bdabd.trips
    WHERE pickup_borough_id = %s AND idh = %s
    """,
    fetch_size=500
)
results = []
start = time.time()

for p in partitions:
    borough_id = p.pickup_borough_id
    idh = p.idh
    count = 0
    rows = session.execute(
        stmt_scan,
        (borough_id, idh),
        timeout=220
    )
    for _ in rows:
        count += 1

    results.append((borough_id, idh, count))

    time.sleep(0.05)

t_counts = time.time() - start

results.sort(key=lambda x: x[2], reverse=True)

print("\n==== PARTITION DISTRIBUTION (rows per partition) ====")
for b, h, c in results:
    print(f"borough={b}, idh={h} -> rows={c}")

print("\n==== TIMING ====")
print(f"Partition discovery: {t_partitions:.3f}s")
print(f"Counting partitions: {t_counts:.3f}s")
print(f"Total time: {t_partitions + t_counts:.3f}s")






results_sorted = sorted(results, key=lambda x: (x[0], x[1]))
boroughs = [b for b, _, _ in results_sorted]
idh_values = [h for _, h, _ in results_sorted]
counts = [c for _, _, c in results_sorted]

unique_boroughs = sorted(set(boroughs))
color_map = {b: color for b, color in zip(unique_boroughs, mcolors.TABLEAU_COLORS)}

colors = [color_map[b] for b in boroughs]

plt.figure(figsize=(15, 5))

plt.bar(range(len(results_sorted)), counts, color=colors, edgecolor='k', width=0.8)

plt.xlabel("Partitions (grouped by borough)")
plt.ylabel("Rows per partition")
plt.title("Partition Distribution by Borough + idh")
plt.xticks([])  # Remove partition labels to reduce clutter

handles = [plt.Rectangle((0,0),1,1,color=color_map[b]) for b in unique_boroughs]
plt.legend(handles, [f"Borough {b}" for b in unique_boroughs], title="Boroughs", bbox_to_anchor=(1.05, 1))

plt.tight_layout()
plt.savefig("/data/partition_distribution_linear.png")
plt.close()
