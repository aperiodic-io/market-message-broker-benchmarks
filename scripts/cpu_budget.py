"""Client CPU validity based on the actual assigned cpuset."""

def client_limit(result, override=None):
    if override is not None:
        return float(override)
    cpuset = result.get("client_cpuset", "")
    cpus = set()
    for part in cpuset.split(","):
        if not part:
            continue
        ends = part.split("-")
        if len(ends) == 1:
            cpus.add(int(ends[0]))
        elif len(ends) == 2:
            cpus.update(range(int(ends[0]), int(ends[1]) + 1))
        else:
            raise ValueError(f"invalid cpuset: {cpuset}")
    # The fraction of the client's CPUs at which a run counts as client-bound. The original
    # harness used 40%: its own floor alone came near that at 10x. The optimized harness (results
    # that record "harness") keeps its schedule well past it: at live 5x its pacer hands every
    # message to the client within 0.4-0.7 ms at p99 with the client at 3.0-3.9 of 8 cores
    # (Leader0, Kafka, Redpanda, RabbitMQ), so it is flagged only at 75%.
    fraction = 0.75 if result.get("harness") else 0.4
    return fraction * len(cpus) if cpus else None
