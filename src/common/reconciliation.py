"""Compare row counts between layers."""


def count_differences(source: dict[str, int], target: dict[str, int]) -> list[str]:
    """One line per file whose row count differs. Empty when everything matches."""
    return [
        f"{path}: source {source.get(path, 0)}, target {target.get(path, 0)}"
        for path in sorted(source.keys() | target.keys())
        if source.get(path, 0) != target.get(path, 0)
    ]
