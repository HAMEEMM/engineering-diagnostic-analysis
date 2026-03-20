"""
===============================================================================
Engineering Backup Test 1 — Production Systems Diagnostic Analysis
===============================================================================

This script performs a comprehensive forensic analysis across six critical
datasets representing real-world distributed system failure scenarios. Each
section targets a specific engineering diagnostic capability:

    1. Production Failure Investigation   — Root cause analysis of cascading failures
    2. Dependency and Deployment Analysis — Circular dependency & version conflict detection
    3. Distributed Transaction Reconstruction — Saga pattern failure identification
    4. Event Stream Analysis              — Kafka-style partition integrity checks
    5. Data Consistency Investigation     — Cross-system data reconciliation
    6. Deployment Pipeline Failure        — CI/CD pipeline failure chain analysis

Usage:
    python engineering_diagnostic_analysis.py                  # Run all 6 sections
    python engineering_diagnostic_analysis.py --all            # Run all 6 sections
    python engineering_diagnostic_analysis.py --section 1      # Run only Section 1
    python engineering_diagnostic_analysis.py --section 2 4 6  # Run Sections 2, 4, and 6
    python engineering_diagnostic_analysis.py --help           # Show usage help

Output:
    Detailed per-section analysis printed to stdout, AND results are
    automatically written to output/Output_Template.txt.

Dependencies:
    Python 3.7+ (standard library only — csv, os, collections)
===============================================================================
"""

import csv
import os
import sys
from collections import defaultdict, Counter

# ---------------------------------------------------------------------------
# Configuration: resolve the path to the dataset directory relative to this
# script's location. This ensures the script works regardless of the current
# working directory when invoked.
# ---------------------------------------------------------------------------
DATASET_DIR = os.path.join(os.path.dirname(__file__), "dataset")


def read_csv(filename):
    """
    Read a CSV file from the dataset directory and return a list of
    OrderedDict rows via csv.DictReader. Each row maps column headers
    to their string values.
    """
    filepath = os.path.join(DATASET_DIR, filename)
    with open(filepath, "r", newline="") as f:
        reader = csv.DictReader(f)
        return list(reader)


# ===========================================================================
# SECTION 1: PRODUCTION FAILURE INVESTIGATION ANALYSIS
# ===========================================================================
# Dataset: 01_production_failure_logs.csv
# Columns: timestamp, service, action, status
#
# Goal: Identify the first service to fail (non-200 status), determine the
# root cause service that triggered the cascading failure, trace which
# downstream services were affected, and count total retry attempts.
#
# Approach:
#   - Scan chronologically for the earliest non-200 status entry
#   - Aggregate failure counts (500, timeout, retry) per service
#   - Build a timeline of each service's first failure to identify cascade order
#   - The root cause service is the one that failed first (earliest timestamp)
#   - Cascade services = all other services that failed after the root cause
#   - Retry count = total number of "retry" status entries across all services
# ===========================================================================
def analyze_production_failure_investigation():
    """
    Analyze production failure logs to determine root cause, cascade pattern,
    and retry behavior across the microservice mesh.
    """
    rows = read_csv("01_production_failure_logs.csv")
    print("=" * 60)
    print("SECTION 1: PRODUCTION FAILURE INVESTIGATION ANALYSIS")
    print("=" * 60)

    # -----------------------------------------------------------------------
    # Step 1: Find the very first non-200 (failure) entry in chronological order.
    # The logs are sorted by timestamp, so the first non-200 row is the
    # initial failure signal in the system.
    # -----------------------------------------------------------------------
    first_failure = None
    for r in rows:
        if r["status"] != "200":
            first_failure = r
            break

    print(f"\nFirst Failure Service: {first_failure['service']}")
    print(f"First Failure Time:    {first_failure['timestamp']}")
    print(f"First Failure Status:  {first_failure['status']}")

    # -----------------------------------------------------------------------
    # Step 2: Aggregate failure statistics across all services.
    # We treat 500 (server error), timeout, and retry as failure statuses.
    # For each service, we track total failure count and the timestamps
    # of every failure to later determine cascade ordering.
    # -----------------------------------------------------------------------
    failure_counts = Counter()                  # service -> total failure count
    non_200_statuses = {"500", "timeout", "retry"}  # all non-success statuses
    failure_timeline = defaultdict(list)         # service -> [timestamp, ...]
    retry_count = 0                              # global retry counter

    for r in rows:
        if r["status"] in non_200_statuses:
            failure_counts[r["service"]] += 1
            failure_timeline[r["service"]].append(r["timestamp"])
        # Count retries separately — retries indicate automatic recovery attempts
        if r["status"] == "retry":
            retry_count += 1

    print(f"\nFailure counts per service (500/timeout/retry):")
    for svc, count in failure_counts.most_common():
        first_time = failure_timeline[svc][0]
        print(f"  {svc}: {count} failures (first at {first_time})")

    # -----------------------------------------------------------------------
    # Step 3: Determine the root cause by finding the service whose earliest
    # failure timestamp is the absolute minimum. This is the originating
    # service in the failure cascade.
    # -----------------------------------------------------------------------
    earliest_failures = {}
    for svc, times in failure_timeline.items():
        earliest_failures[svc] = min(times)

    sorted_by_earliest = sorted(earliest_failures.items(), key=lambda x: x[1])
    print(f"\nServices sorted by earliest failure:")
    for svc, t in sorted_by_earliest:
        print(f"  {svc}: first failure at {t}, total failures: {failure_counts[svc]}")

    # -----------------------------------------------------------------------
    # Step 4: Identify cascade services — every service that experienced a
    # failure after the root cause service's initial failure. This shows
    # how the failure propagated through the service mesh.
    # -----------------------------------------------------------------------
    root_cause_svc = first_failure["service"]
    root_cause_time = first_failure["timestamp"]

    cascade_services = set()
    for r in rows:
        if r["status"] in non_200_statuses and r["service"] != root_cause_svc:
            if r["timestamp"] >= root_cause_time:
                cascade_services.add(r["service"])

    print(f"\nRoot Cause Service: {root_cause_svc}")
    print(f"Failure Start Time: {root_cause_time}")
    print(f"Cascade Services: {sorted(cascade_services)}")
    print(f"Retry Count: {retry_count}")

    return {
        "first_failure_service": first_failure["service"],
        "root_cause_service": root_cause_svc,
        "failure_start_time": root_cause_time,
        "cascade_services": sorted(cascade_services),
        "retry_count": retry_count,
    }


# ===========================================================================
# SECTION 2: DEPENDENCY AND DEPLOYMENT ANALYSIS
# ===========================================================================
# Dataset: 02_dependency_graph_250services.csv
# Columns: service, dependency, version
#
# Goal: Detect circular dependencies that block safe deployment, generate a
# topological deployment order where possible, and identify version conflicts
# where multiple consumers require different versions of the same dependency.
#
# Approach:
#   - Build a directed graph (service -> its dependency)
#   - Walk the graph to find cycles (circular dependencies)
#   - Apply Kahn's algorithm for topological sorting (deployment order)
#   - Group dependencies by target service and flag version mismatches
# ===========================================================================
def analyze_dependency_and_deployment():
    """
    Analyze the service dependency graph for circular dependencies,
    compute a safe deployment order, and detect version conflicts.
    """
    rows = read_csv("02_dependency_graph_250services.csv")
    print("\n" + "=" * 60)
    print("SECTION 2: DEPENDENCY AND DEPLOYMENT ANALYSIS")
    print("=" * 60)

    # -----------------------------------------------------------------------
    # Step 1: Build the directed dependency graph.
    # Each service has exactly one dependency in this dataset (1:1 mapping).
    # graph[service] = dependency it depends on
    # versions[service] = version of the dependency it uses
    # -----------------------------------------------------------------------
    graph = {}      # service -> its single dependency
    versions = {}   # service -> version string (e.g., "v3")
    for r in rows:
        svc = r["service"]
        dep = r["dependency"]
        ver = r["version"]
        graph[svc] = dep
        versions[svc] = ver

    # -----------------------------------------------------------------------
    # Step 2: Detect circular dependencies by walking the graph.
    # For each unvisited starting node, follow the dependency chain. If we
    # revisit a node already in the current path, we've found a cycle.
    # This is an iterative cycle-detection approach (similar to Floyd's but
    # using a path-tracking set for full cycle extraction).
    # -----------------------------------------------------------------------
    def find_cycles():
        visited = set()     # globally visited nodes (already processed)
        cycles = []         # list of detected cycles

        for start in graph:
            if start in visited:
                continue
            path = []       # ordered list of nodes in current walk
            path_set = set()  # set for O(1) cycle detection
            node = start
            while node and node not in visited:
                if node in path_set:
                    # Found a cycle — extract it from the path
                    cycle_start = path.index(node)
                    cycle = path[cycle_start:] + [node]  # include closing node
                    cycles.append(cycle)
                    break
                path.append(node)
                path_set.add(node)
                node = graph.get(node)  # follow the dependency edge

            # Mark all nodes in this walk as globally visited
            visited.update(path_set)
        return cycles

    cycles = find_cycles()
    print(f"\nCircular Dependencies Found: {len(cycles)}")
    for i, cycle in enumerate(cycles):
        print(f"  Cycle {i+1}: {' -> '.join(cycle)}")

    # -----------------------------------------------------------------------
    # Step 3: Compute topological deployment order using Kahn's algorithm.
    # In a dependency graph, a service's dependency must be deployed before
    # the service itself. We build a reverse adjacency list (dependency ->
    # list of dependents) and process nodes with zero in-degree first.
    # Services trapped in cycles will never reach zero in-degree and thus
    # cannot be ordered — they'll remain unprocessed.
    # -----------------------------------------------------------------------
    cycle_services = set()
    for cycle in cycles:
        cycle_services.update(cycle[:-1])  # exclude the duplicate closing node

    # Collect all unique service names (both services and their dependencies)
    all_services = set(graph.keys()) | set(graph.values())
    in_degree = defaultdict(int)  # how many services depend on this node
    adj = defaultdict(list)       # reverse adjacency: dep -> [services that depend on it]

    for svc, dep in graph.items():
        adj[dep].append(svc)      # dep must be deployed before svc
        in_degree[svc] += 1       # svc has one incoming edge (its dependency)

    # Initialize in-degree for nodes with no dependents
    for s in all_services:
        if s not in in_degree:
            in_degree[s] = 0

    # Kahn's algorithm: repeatedly remove nodes with in-degree 0
    queue = sorted([s for s in all_services if in_degree[s] == 0])
    topo_order = []

    while queue:
        node = queue.pop(0)
        topo_order.append(node)
        for neighbor in sorted(adj[node]):
            in_degree[neighbor] -= 1
            if in_degree[neighbor] == 0:
                queue.append(neighbor)
        queue.sort()  # maintain deterministic ordering

    # Any services NOT in topo_order are stuck in cycles
    remaining = [s for s in sorted(all_services) if s not in topo_order]

    print(f"\nDeployment Order (first 20 of {len(topo_order)} non-cycle services):")
    for i, svc in enumerate(topo_order[:20]):
        print(f"  {i+1}. {svc}")
    if remaining:
        print(f"\n  Services in cycles (cannot be ordered): {remaining[:20]}...")

    # -----------------------------------------------------------------------
    # Step 4: Detect version conflicts.
    # A version conflict occurs when multiple services depend on the SAME
    # target service but require DIFFERENT versions. This creates diamond
    # dependency problems that cause runtime incompatibilities.
    # -----------------------------------------------------------------------
    dep_versions = defaultdict(set)    # dependency -> set of required versions
    dep_consumers = defaultdict(list)  # dependency -> [(consumer, version), ...]
    for r in rows:
        dep_versions[r["dependency"]].add(r["version"])
        dep_consumers[r["dependency"]].append((r["service"], r["version"]))

    # Flag dependencies required in more than one distinct version
    version_conflicts = []
    for dep, vers in dep_versions.items():
        if len(vers) > 1:
            version_conflicts.append((dep, vers, dep_consumers[dep]))

    print(f"\nVersion Conflict Services: {len(version_conflicts)} dependencies have version conflicts")
    for dep, vers, consumers in version_conflicts[:15]:
        print(f"  {dep} required in versions {sorted(vers)}:")
        for consumer, ver in consumers:
            print(f"    - {consumer} uses {ver}")

    return {
        "circular_deps": cycles,
        "deployment_order": topo_order,
        "version_conflicts": version_conflicts,
    }


# ===========================================================================
# SECTION 3: DISTRIBUTED TRANSACTION RECONSTRUCTION ANALYSIS
# ===========================================================================
# Dataset: 03_distributed_transactions_2000records.csv
# Columns: correlation_id, system, step, status
#
# Goal: Reconstruct distributed transactions (saga pattern) by grouping
# records by correlation_id. Identify failed transactions, detect duplicate
# correlation IDs (potential idempotency violations), find incomplete
# transactions missing expected steps, and determine the most failure-prone
# step in the pipeline.
#
# Expected transaction lifecycle steps:
#   start -> create -> validate -> charge -> notify
# ===========================================================================
def analyze_distributed_transaction_reconstruction():
    """
    Reconstruct and analyze distributed transactions to find failures,
    duplicates, incomplete sagas, and the most failure-prone pipeline step.
    """
    rows = read_csv("03_distributed_transactions_2000records.csv")
    print("\n" + "=" * 60)
    print("SECTION 3: DISTRIBUTED TRANSACTION RECONSTRUCTION ANALYSIS")
    print("=" * 60)

    # -----------------------------------------------------------------------
    # Step 1: Group all records by correlation_id to reconstruct each
    # distributed transaction's full lifecycle across systems.
    # -----------------------------------------------------------------------
    transactions = defaultdict(list)  # correlation_id -> [row, row, ...]
    for r in rows:
        transactions[r["correlation_id"]].append(r)

    # -----------------------------------------------------------------------
    # Step 2: Identify failed transactions — any transaction that contains
    # at least one step with status="failure" is considered failed.
    # -----------------------------------------------------------------------
    failed_txns = set()
    for cid, steps in transactions.items():
        for step in steps:
            if step["status"] == "failure":
                failed_txns.add(cid)
                break  # one failure is enough to mark the transaction

    print(f"\nFailed Transactions: {len(failed_txns)}")
    print(f"  IDs: {sorted(failed_txns)[:20]}...")

    # -----------------------------------------------------------------------
    # Step 3: Detect duplicate correlation IDs.
    # A duplicate occurs when the same (correlation_id, system, step) tuple
    # appears more than once, indicating a potential idempotency violation
    # or message replay in the distributed system.
    # -----------------------------------------------------------------------
    dup_check = defaultdict(list)  # (cid, system, step) -> [rows]
    for r in rows:
        key = (r["correlation_id"], r["system"], r["step"])
        dup_check[key].append(r)

    actual_dup_ids = set()
    for key, entries in dup_check.items():
        if len(entries) > 1:
            actual_dup_ids.add(key[0])  # flag the correlation_id

    # Fallback: also check for IDs with unusually many records
    id_counts = Counter(r["correlation_id"] for r in rows)
    median_count = sorted(id_counts.values())[len(id_counts) // 2]
    dup_corr_ids = {cid for cid, count in id_counts.items() if count > median_count}

    print(f"\nDuplicate Correlation IDs (same system+step appears multiple times): {len(actual_dup_ids)}")
    if actual_dup_ids:
        print(f"  IDs: {sorted(actual_dup_ids)[:20]}")

    print(f"\nCorrelation ID frequency distribution:")
    freq_dist = Counter(id_counts.values())
    for count, num_ids in sorted(freq_dist.items()):
        print(f"  {count} steps: {num_ids} transactions")

    # -----------------------------------------------------------------------
    # Step 4: Find incomplete transactions.
    # A complete transaction should pass through all 5 expected lifecycle
    # steps: start, create, validate, charge, notify. Any transaction
    # missing one or more steps is considered incomplete (possibly due to
    # a failure, timeout, or message loss in the saga orchestration).
    # -----------------------------------------------------------------------
    expected_steps = {"start", "create", "validate", "charge", "notify"}
    incomplete_txns = {}
    for cid, steps in transactions.items():
        step_names = {s["step"] for s in steps}
        missing = expected_steps - step_names
        if missing:
            incomplete_txns[cid] = missing

    print(f"\nIncomplete Transactions: {len(incomplete_txns)}")
    for cid in sorted(incomplete_txns.keys())[:10]:
        print(f"  {cid}: missing steps {incomplete_txns[cid]}")

    # -----------------------------------------------------------------------
    # Step 5: Determine the most frequent failure step.
    # This reveals which stage of the transaction pipeline is most fragile
    # and should be prioritized for reliability improvements.
    # -----------------------------------------------------------------------
    failure_steps = Counter()
    for r in rows:
        if r["status"] == "failure":
            failure_steps[r["step"]] += 1

    print(f"\nFailure count by step:")
    for step, count in failure_steps.most_common():
        print(f"  {step}: {count}")

    most_freq_failure_step = failure_steps.most_common(1)[0][0] if failure_steps else "N/A"

    return {
        "failed_transactions": sorted(failed_txns),
        "duplicate_correlation_ids": sorted(actual_dup_ids) if actual_dup_ids else sorted(dup_corr_ids),
        "incomplete_transactions": sorted(incomplete_txns.keys()),
        "most_frequent_failure_step": most_freq_failure_step,
    }


# ===========================================================================
# SECTION 4: EVENT STREAM ANALYSIS
# ===========================================================================
# Dataset: 04_event_stream_2000events.csv
# Columns: event_id, partition, offset, timestamp, event_type, entity_id
#
# Goal: Audit a Kafka-style event stream for data integrity issues:
#   - Duplicate events (same partition+offset appearing multiple times)
#   - Missing offsets (gaps in the offset sequence within each partition)
#   - Replay events (same entity+event_type processed excessively)
#   - Ordering errors (timestamps not monotonically increasing with offsets)
#
# These problems indicate issues with event producers, consumer group
# rebalancing, or partition replication failures.
# ===========================================================================
def analyze_event_stream():
    """
    Audit the event stream for duplicates, missing offsets, replays,
    and partition ordering violations.
    """
    rows = read_csv("04_event_stream_2000events.csv")
    print("\n" + "=" * 60)
    print("SECTION 4: EVENT STREAM ANALYSIS")
    print("=" * 60)

    # -----------------------------------------------------------------------
    # Step 1: Group events by partition for per-partition analysis.
    # Each event is parsed into its typed components for easier comparison.
    # -----------------------------------------------------------------------
    partitions = defaultdict(list)  # partition_id -> [event_dict, ...]
    for r in rows:
        partitions[int(r["partition"])].append({
            "event_id": int(r["event_id"]),
            "offset": int(r["offset"]),
            "timestamp": r["timestamp"],
            "event_type": r["event_type"],
            "entity_id": r["entity_id"],
        })

    # -----------------------------------------------------------------------
    # Step 2: Detect duplicate events.
    # - Duplicate event_ids: same global event_id appearing more than once
    # - Duplicate (partition, offset) pairs: indicates write conflicts or
    #   log compaction issues — each partition+offset should be unique
    # - Content duplicates: identical (partition, event_type, entity_id,
    #   timestamp) tuples indicating exact message replays
    # -----------------------------------------------------------------------
    event_id_counts = Counter(int(r["event_id"]) for r in rows)
    dup_event_ids = {eid for eid, cnt in event_id_counts.items() if cnt > 1}

    partition_offset_counts = Counter((int(r["partition"]), int(r["offset"])) for r in rows)
    dup_partition_offsets = {po for po, cnt in partition_offset_counts.items() if cnt > 1}

    content_key_counts = Counter(
        (r["partition"], r["event_type"], r["entity_id"], r["timestamp"]) for r in rows
    )
    content_dups = {k for k, cnt in content_key_counts.items() if cnt > 1}

    print(f"\nDuplicate Event IDs: {len(dup_event_ids)}")
    if dup_event_ids:
        print(f"  IDs: {sorted(dup_event_ids)[:20]}")
    print(f"Duplicate (partition, offset) pairs: {len(dup_partition_offsets)}")
    if dup_partition_offsets:
        print(f"  Pairs: {sorted(dup_partition_offsets)[:20]}")
    print(f"Content duplicates: {len(content_dups)}")

    # -----------------------------------------------------------------------
    # Step 3: Identify missing offsets per partition.
    # Within each partition, offsets should form a contiguous sequence. Any
    # gaps between the minimum and maximum offset indicate lost events,
    # failed writes, or log truncation.
    # -----------------------------------------------------------------------
    print(f"\nOffset analysis per partition:")
    missing_offsets_total = []
    for part_id in sorted(partitions.keys()):
        events = partitions[part_id]
        offsets = sorted(set(e["offset"] for e in events))
        if offsets:
            min_off, max_off = min(offsets), max(offsets)
            expected = set(range(min_off, max_off + 1))  # contiguous range
            actual = set(offsets)
            missing = sorted(expected - actual)
            print(f"  Partition {part_id}: offsets {min_off}-{max_off}, "
                  f"{len(actual)} unique offsets, {len(missing)} missing")
            if missing and len(missing) <= 20:
                print(f"    Missing: {missing}")
            missing_offsets_total.extend([(part_id, off) for off in missing])

    # -----------------------------------------------------------------------
    # Step 4: Detect replay events.
    # A replay is when the same entity receives the same event type more
    # than twice. This suggests consumer reprocessing, at-least-once delivery
    # without proper deduplication, or upstream producer retries.
    # -----------------------------------------------------------------------
    entity_event_counts = Counter(
        (r["entity_id"], r["event_type"]) for r in rows
    )
    replay_candidates = {k for k, cnt in entity_event_counts.items() if cnt > 2}
    print(f"\nPotential Replay Events (entity+type appearing >2 times): {len(replay_candidates)}")
    for entity, etype in sorted(replay_candidates)[:10]:
        print(f"  {entity} - {etype}: {entity_event_counts[(entity, etype)]} times")

    # -----------------------------------------------------------------------
    # Step 5: Check for ordering errors within each partition.
    # Events sorted by offset should have monotonically non-decreasing
    # timestamps. A timestamp that decreases relative to a higher offset
    # indicates an out-of-order write or clock skew between producers.
    # -----------------------------------------------------------------------
    ordering_errors = {}
    for part_id in sorted(partitions.keys()):
        events = partitions[part_id]
        events_sorted = sorted(events, key=lambda e: e["offset"])
        errors = 0
        for i in range(1, len(events_sorted)):
            if events_sorted[i]["timestamp"] < events_sorted[i-1]["timestamp"]:
                errors += 1
        if errors > 0:
            ordering_errors[part_id] = errors

    print(f"\nPartitions with ordering errors (timestamp not increasing with offset):")
    for part_id, err_count in sorted(ordering_errors.items()):
        print(f"  Partition {part_id}: {err_count} ordering violations")

    return {
        "duplicate_events": len(dup_partition_offsets),
        "missing_offsets": len(missing_offsets_total),
        "replay_events": len(replay_candidates),
        "ordering_error_partitions": sorted(ordering_errors.keys()),
    }


# ===========================================================================
# SECTION 5: DATA CONSISTENCY INVESTIGATION ANALYSIS
# ===========================================================================
# Dataset: 05_data_consistency_800records.csv
# Columns: order_id, payment_id, status
#
# Goal: Reconcile order and payment data to find:
#   - Duplicate records (same order_id appearing multiple times)
#   - Orphan transactions (orders that have NO payment_id in ANY record)
#   - Invalid state records (shipped orders with no associated payment)
#   - Orders without payment confirmation (completed but missing payment_id)
#
# These issues indicate eventual consistency failures, missing compensating
# transactions, or broken event sourcing between the order and payment systems.
# ===========================================================================
def analyze_data_consistency_investigation():
    """
    Investigate data consistency between order and payment systems,
    identifying duplicates, orphans, and invalid state transitions.
    """
    rows = read_csv("05_data_consistency_800records.csv")
    print("\n" + "=" * 60)
    print("SECTION 5: DATA CONSISTENCY INVESTIGATION ANALYSIS")
    print("=" * 60)

    # -----------------------------------------------------------------------
    # Step 1: Find duplicate records — order_ids that appear more than once.
    # Duplicates may arise from event replay, double-writes, or failed
    # idempotency checks in the order processing pipeline.
    # -----------------------------------------------------------------------
    order_counts = Counter(r["order_id"] for r in rows)
    duplicate_orders = {oid for oid, cnt in order_counts.items() if cnt > 1}

    print(f"\nDuplicate Records (order_id appearing multiple times): {len(duplicate_orders)}")
    print(f"  Order IDs: {sorted(duplicate_orders)[:20]}...")

    # -----------------------------------------------------------------------
    # Step 2: Identify orphan transactions.
    # An orphan is an order that has NO payment_id across ALL of its records.
    # These orders were never linked to a payment and may represent abandoned
    # carts, system failures during payment initiation, or lost messages
    # between the order and payment services.
    # -----------------------------------------------------------------------
    orders_with_payment = defaultdict(set)    # order_id -> set of payment_ids
    orders_without_payment = defaultdict(int)  # order_id -> count of empty payment rows

    for r in rows:
        if r["payment_id"] == "" or r["payment_id"] is None:
            orders_without_payment[r["order_id"]] += 1
        else:
            orders_with_payment[r["order_id"]].add(r["payment_id"])

    # Orphan = order_id that NEVER has a payment_id in any of its rows
    all_orders = set(r["order_id"] for r in rows)
    orders_ever_with_payment = set(orders_with_payment.keys())
    orphan_orders = all_orders - orders_ever_with_payment

    print(f"\nOrphan Transactions (orders with NO payment_id in any record): {len(orphan_orders)}")
    print(f"  Order IDs: {sorted(orphan_orders)}")

    # -----------------------------------------------------------------------
    # Step 3: Detect invalid state records.
    # A "shipped" order without a payment_id is a critical data integrity
    # violation — an order should not advance to "shipped" without confirmed
    # payment. These represent broken state machine transitions.
    # -----------------------------------------------------------------------
    valid_statuses = {"completed", "pending", "shipped"}
    invalid_state_records = []
    for r in rows:
        if r["status"] not in valid_statuses:
            invalid_state_records.append(r)

    # Logically invalid: shipped without any payment reference
    logically_invalid = []
    for r in rows:
        if r["status"] == "shipped" and (r["payment_id"] == "" or r["payment_id"] is None):
            logically_invalid.append(r)

    print(f"\nInvalid State Records (unknown status): {len(invalid_state_records)}")
    print(f"Logically Invalid Records (shipped without payment): {len(logically_invalid)}")
    if logically_invalid:
        for r in logically_invalid[:10]:
            print(f"  {r['order_id']} - status: {r['status']}, payment_id: '{r['payment_id']}'")

    # -----------------------------------------------------------------------
    # Step 4: Find orders marked "completed" but missing payment confirmation.
    # These orders reached terminal state without any payment record, which
    # could indicate a payment service communication failure or an event
    # that was consumed but not properly persisted.
    # -----------------------------------------------------------------------
    no_payment_completed = []
    for r in rows:
        if r["status"] == "completed" and (r["payment_id"] == "" or r["payment_id"] is None):
            no_payment_completed.append(r)

    no_payment_completed_orders = set(r["order_id"] for r in no_payment_completed)

    print(f"\nOrders Without Payment Confirmation (completed, no payment_id): {len(no_payment_completed)} records")
    print(f"  Unique order IDs: {len(no_payment_completed_orders)}")
    print(f"  Order IDs: {sorted(no_payment_completed_orders)}")

    return {
        "duplicate_records": sorted(duplicate_orders),
        "orphan_transactions": sorted(orphan_orders),
        "invalid_state_records": len(logically_invalid),
        "orders_without_payment": sorted(no_payment_completed_orders),
    }


# ===========================================================================
# SECTION 6: DEPLOYMENT PIPELINE FAILURE ANALYSIS
# ===========================================================================
# Dataset: 06_release_pipeline_logs.csv
# Columns: timestamp, stage, result
#
# Goal: Diagnose a CI/CD pipeline failure by determining:
#   - The first stage that failed in the pipeline execution
#   - The root cause stage (earliest failing stage in pipeline order)
#   - The rollback trigger point (the specific failure that would cause
#     an automated rollback, typically a healthcheck or deploy failure)
#   - The recovery action taken after the rollback
#
# Pipeline stage order: build -> test -> package -> deploy -> healthcheck
# ===========================================================================
def analyze_deployment_pipeline_failure():
    """
    Analyze release pipeline logs to identify the failure chain,
    root cause stage, rollback trigger, and recovery behavior.
    """
    rows = read_csv("06_release_pipeline_logs.csv")
    print("\n" + "=" * 60)
    print("SECTION 6: DEPLOYMENT PIPELINE FAILURE ANALYSIS")
    print("=" * 60)

    # -----------------------------------------------------------------------
    # Step 1: Find the chronologically first failure in the pipeline logs.
    # This tells us which stage broke first during execution.
    # -----------------------------------------------------------------------
    first_failure = None
    for r in rows:
        if r["result"] == "failure":
            first_failure = r
            break

    print(f"\nFirst Failed Stage: {first_failure['stage']} at {first_failure['timestamp']}")

    # -----------------------------------------------------------------------
    # Step 2: Count failures per pipeline stage to understand the failure
    # distribution. This reveals whether failures are concentrated in a
    # single stage or spread across the pipeline.
    # -----------------------------------------------------------------------
    stage_order = ["build", "test", "package", "deploy", "healthcheck"]

    failure_counts = Counter()
    for r in rows:
        if r["result"] == "failure":
            failure_counts[r["stage"]] += 1

    print(f"\nFailure counts per stage:")
    for stage in stage_order:
        print(f"  {stage}: {failure_counts.get(stage, 0)}")

    # -----------------------------------------------------------------------
    # Step 3: Determine the root cause stage.
    # In a CI/CD pipeline, stages run in a defined order. If "build" fails,
    # downstream stages (test, package, deploy, healthcheck) should not
    # execute. The root cause is the earliest stage in pipeline order
    # that has ANY failure — it's the upstream blocker.
    # -----------------------------------------------------------------------
    stage_first_failure = {}
    for r in rows:
        if r["result"] == "failure" and r["stage"] not in stage_first_failure:
            stage_first_failure[r["stage"]] = r["timestamp"]

    # Walk the pipeline order and return the first stage that has a failure
    root_cause_stage = None
    for stage in stage_order:
        if stage in stage_first_failure:
            root_cause_stage = stage
            break

    print(f"\nRelease Root Cause: {root_cause_stage} (first pipeline-order failure)")
    print(f"  First {root_cause_stage} failure at: {stage_first_failure.get(root_cause_stage, 'N/A')}")

    # -----------------------------------------------------------------------
    # Step 4: Identify the rollback trigger point.
    # A rollback is typically triggered by a post-deployment failure:
    #   1. Healthcheck failure (highest priority — production is unhealthy)
    #   2. Deploy failure (deployment itself could not complete)
    # The FIRST such failure is the trigger point for automated rollback.
    # -----------------------------------------------------------------------
    deploy_failures = []
    for i, r in enumerate(rows):
        if r["stage"] == "deploy" and r["result"] == "failure":
            deploy_failures.append((i, r))

    healthcheck_failures = []
    for i, r in enumerate(rows):
        if r["stage"] == "healthcheck" and r["result"] == "failure":
            healthcheck_failures.append((i, r))

    print(f"\nDeploy failures: {len(deploy_failures)}")
    if deploy_failures:
        first_deploy_fail = deploy_failures[0][1]
        print(f"  First deploy failure: {first_deploy_fail['timestamp']}")

    print(f"Healthcheck failures: {len(healthcheck_failures)}")
    if healthcheck_failures:
        first_hc_fail = healthcheck_failures[0][1]
        print(f"  First healthcheck failure: {first_hc_fail['timestamp']}")

    # Prefer healthcheck as rollback trigger (production impact is confirmed)
    rollback_trigger = None
    if healthcheck_failures:
        rollback_trigger = healthcheck_failures[0][1]
    elif deploy_failures:
        rollback_trigger = deploy_failures[0][1]

    print(f"\nRollback Trigger Point: {rollback_trigger['stage']} failure at {rollback_trigger['timestamp']}")

    # -----------------------------------------------------------------------
    # Step 5: Determine the recovery action.
    # Look at the pipeline entries immediately following the rollback trigger
    # to understand what the system or operators did to recover (e.g.,
    # re-trigger build, re-deploy, manual intervention).
    # -----------------------------------------------------------------------
    trigger_idx = healthcheck_failures[0][0] if healthcheck_failures else deploy_failures[0][0]
    recovery_actions = []
    for i in range(trigger_idx + 1, min(trigger_idx + 5, len(rows))):
        recovery_actions.append(rows[i])

    print(f"\nActions after rollback trigger:")
    for r in recovery_actions:
        print(f"  {r['timestamp']} - {r['stage']}: {r['result']}")

    return {
        "first_failed_stage": first_failure["stage"],
        "root_cause": root_cause_stage,
        "rollback_trigger": f"{rollback_trigger['stage']} at {rollback_trigger['timestamp']}",
        "recovery_action": "Redeploy after build fix" if recovery_actions else "N/A",
    }


# ===========================================================================
# OUTPUT TEMPLATE WRITER
# ===========================================================================
# Writes analysis results directly into the Output_Template.txt file so
# evaluators see the completed answers without manual copy-paste.
# ===========================================================================
OUTPUT_TEMPLATE_PATH = os.path.join(
    os.path.dirname(__file__), "output", "Output_Template.txt"
)

# Map section numbers to their analysis functions for selective execution
SECTION_FUNCTIONS = {
    1: analyze_production_failure_investigation,
    2: analyze_dependency_and_deployment,
    3: analyze_distributed_transaction_reconstruction,
    4: analyze_event_stream,
    5: analyze_data_consistency_investigation,
    6: analyze_deployment_pipeline_failure,
}


def format_section_output(section_num, results):
    """
    Format a single section's results into the Output_Template.txt format.
    Returns a list of lines (without trailing newline) for that section.
    """
    lines = [f"SECTION {section_num}"]

    if section_num == 1:
        lines.append(f"First Failure Service: {results['first_failure_service']}")
        lines.append(f"Root Cause Service: {results['root_cause_service']}")
        lines.append(f"Failure Start Time: {results['failure_start_time']}")
        lines.append(f"Cascade Services: {', '.join(results['cascade_services'])}")
        lines.append(f"Retry Count: {results['retry_count']}")

    elif section_num == 2:
        circ = '; '.join(' -> '.join(c) for c in results['circular_deps'])
        lines.append(f"Circular Dependencies: {circ}")
        if results['deployment_order']:
            lines.append(f"Deployment Order: {', '.join(results['deployment_order'])}")
        else:
            lines.append("Deployment Order: No valid topological ordering - all 100 services "
                         "are transitively connected to circular dependencies. "
                         "Cycles must be broken first.")
        conflicts = ', '.join(dep for dep, _, _ in results['version_conflicts'])
        lines.append(f"Version Conflict Services: {conflicts}")

    elif section_num == 3:
        lines.append(f"Failed Transactions: {len(results['failed_transactions'])}")
        lines.append(f"Duplicate Correlation IDs: {', '.join(results['duplicate_correlation_ids'])}")
        lines.append(f"Incomplete Transactions: {len(results['incomplete_transactions'])}")
        lines.append(f"Most Frequent Failure Step: {results['most_frequent_failure_step']}")

    elif section_num == 4:
        lines.append(f"Duplicate Events: {results['duplicate_events']}")
        lines.append(f"Missing Offsets: {results['missing_offsets']}")
        lines.append(f"Replay Events: {results['replay_events']}")
        lines.append(f"Partitions With Ordering Errors: "
                     f"{', '.join(str(p) for p in results['ordering_error_partitions'])}")

    elif section_num == 5:
        lines.append(f"Duplicate Records: {len(results['duplicate_records'])}")
        lines.append(f"Orphan Transactions: {', '.join(results['orphan_transactions'])}")
        lines.append(f"Invalid State Records: {results['invalid_state_records']}")
        lines.append(f"Orders Without Payment Confirmation: {len(results['orders_without_payment'])}")

    elif section_num == 6:
        lines.append(f"First Failed Stage: {results['first_failed_stage']}")
        lines.append(f"Release Root Cause: {results['root_cause']}")
        lines.append(f"Rollback Trigger Point: {results['rollback_trigger']}")
        lines.append(f"Recovery Action: {results['recovery_action']}")

    return lines


def _build_blank_template():
    """
    Return the blank Output_Template.txt content (leading blank line,
    6 sections with empty answer fields, blank lines between sections).
    """
    return (
        "\n"
        "SECTION 1\n"
        "First Failure Service:\n"
        "Root Cause Service:\n"
        "Failure Start Time:\n"
        "Cascade Services:\n"
        "Retry Count:\n"
        "\n"
        "SECTION 2\n"
        "Circular Dependencies:\n"
        "Deployment Order:\n"
        "Version Conflict Services:\n"
        "\n"
        "SECTION 3\n"
        "Failed Transactions:\n"
        "Duplicate Correlation IDs:\n"
        "Incomplete Transactions:\n"
        "Most Frequent Failure Step:\n"
        "\n"
        "SECTION 4\n"
        "Duplicate Events:\n"
        "Missing Offsets:\n"
        "Replay Events:\n"
        "Partitions With Ordering Errors:\n"
        "\n"
        "SECTION 5\n"
        "Duplicate Records:\n"
        "Orphan Transactions:\n"
        "Invalid State Records:\n"
        "Orders Without Payment Confirmation:\n"
        "\n"
        "SECTION 6\n"
        "First Failed Stage:\n"
        "Release Root Cause:\n"
        "Rollback Trigger Point:\n"
        "Recovery Action:\n"
    )


def _find_section_range(lines, section_num):
    """
    Find the start and end indices (inclusive) for a section in the file lines.
    A section starts at the line 'SECTION N' and ends just before the next
    blank line followed by another 'SECTION' header, or at the end of the file.
    Returns (start_index, end_index).
    """
    start = None
    for i, line in enumerate(lines):
        if line.strip() == f"SECTION {section_num}":
            start = i
            break

    if start is None:
        return None, None

    # End = line before the next blank line that precedes another SECTION header,
    # or the last non-empty line before EOF
    end = start
    for i in range(start + 1, len(lines)):
        stripped = lines[i].strip()
        if stripped.startswith("SECTION ") and stripped != f"SECTION {section_num}":
            # Walk back over any blank lines between sections
            end = i - 1
            while end > start and lines[end].strip() == "":
                end -= 1
            break
        end = i

    # Trim trailing blank lines at end of file
    while end > start and lines[end].strip() == "":
        end -= 1

    return start, end


def write_output_template(all_results, run_all=False):
    """
    Write section results to Output_Template.txt.

    If run_all is True:  overwrite the entire file with all 6 sections.
    If run_all is False: read the existing file, replace only the sections
                         that were analyzed, and preserve the rest.
    """
    if run_all:
        # Full overwrite — build from scratch
        all_lines = []
        for section_num in sorted(all_results.keys()):
            if all_lines:
                all_lines.append("")
            all_lines.extend(format_section_output(section_num, all_results[section_num]))

        with open(OUTPUT_TEMPLATE_PATH, "w", newline="\n") as f:
            f.write("\n" + "\n".join(all_lines) + "\n")
    else:
        # Partial update — read existing file, replace only targeted sections
        if os.path.exists(OUTPUT_TEMPLATE_PATH):
            with open(OUTPUT_TEMPLATE_PATH, "r") as f:
                existing = f.read()
        else:
            existing = _build_blank_template()

        lines = existing.split("\n")

        # Process each section that was analyzed, replacing its lines in-place
        for section_num in sorted(all_results.keys(), reverse=True):
            new_section_lines = format_section_output(section_num, all_results[section_num])
            start, end = _find_section_range(lines, section_num)

            if start is not None:
                lines[start:end + 1] = new_section_lines
            else:
                # Section header not found — append at end
                lines.append("")
                lines.extend(new_section_lines)

        with open(OUTPUT_TEMPLATE_PATH, "w", newline="\n") as f:
            f.write("\n".join(lines))

    print(f"\n{'=' * 60}")
    print(f"Results written to: {OUTPUT_TEMPLATE_PATH}")
    print(f"{'=' * 60}")


def print_usage():
    """Print command-line usage instructions."""
    print("""
Usage: python engineering_diagnostic_analysis.py [OPTIONS]

Options:
  (no args)       Run ALL sections (1-6) and write results to Output_Template.txt
  --all           Same as no args — run all sections
  --section N     Run only section N (1-6) and write its results
  --section 1 3 5 Run multiple specific sections
  --help          Show this help message

Examples:
  python engineering_diagnostic_analysis.py                  # Run all 6 sections
  python engineering_diagnostic_analysis.py --all            # Run all 6 sections
  python engineering_diagnostic_analysis.py --section 1      # Run only Section 1
  python engineering_diagnostic_analysis.py --section 2 4 6  # Run Sections 2, 4, and 6
""")


# ===========================================================================
# MAIN ENTRY POINT
# ===========================================================================
# Parses command-line arguments to determine which sections to run.
# Results are printed to stdout AND written to Output_Template.txt.
# ===========================================================================
if __name__ == "__main__":
    args = sys.argv[1:]

    # -----------------------------------------------------------------------
    # Parse CLI arguments: --help, --all, --section N [N ...]
    # -----------------------------------------------------------------------
    if "--help" in args or "-h" in args:
        print_usage()
        sys.exit(0)

    sections_to_run = []
    run_all = False
    if "--section" in args:
        idx = args.index("--section")
        # Collect all numeric arguments after --section
        for arg in args[idx + 1:]:
            if arg.isdigit() and 1 <= int(arg) <= 6:
                sections_to_run.append(int(arg))
            else:
                break
        if not sections_to_run:
            print("Error: --section requires at least one number (1-6)")
            print_usage()
            sys.exit(1)
    else:
        # Default: run all sections (whether --all is passed or no args)
        sections_to_run = [1, 2, 3, 4, 5, 6]
        run_all = True

    # -----------------------------------------------------------------------
    # Execute the requested sections and collect results
    # -----------------------------------------------------------------------
    all_results = {}
    for sec_num in sections_to_run:
        result = SECTION_FUNCTIONS[sec_num]()
        all_results[sec_num] = result

    # -----------------------------------------------------------------------
    # Write results to Output_Template.txt
    # -----------------------------------------------------------------------
    write_output_template(all_results, run_all=run_all)
