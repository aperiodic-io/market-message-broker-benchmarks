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
    return 0.4 * len(cpus) if cpus else None
