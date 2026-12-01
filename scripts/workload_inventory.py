"""Inventory the reference catalogue using structural equality of definitions."""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path


COMPONENTS = {
    "OPERATION_COUNT": ("row_count",),
    "OPERATION_SUM": ("amount_count", "amount_sum"),
    "OPERATION_AVERAGE": ("amount_count", "amount_sum"),
    "OPERATION_MAX": ("amount_max",),
    "OPERATION_VARIANCE": ("amount_count", "amount_sum", "amount_square_sum"),
    "OPERATION_UNIQUE_COUNT": ("distinct_set",),
    "OPERATION_APPROX_UNIQUE_COUNT": ("distinct_sketch",),
}


def canonical(value: object) -> str:
    """Return a stable signature with JSON object keys in canonical order."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def identity(definition: dict) -> tuple[str, int]:
    """Return the versioned name of a fixture definition."""
    metadata = definition["meta_data"]
    return metadata["name"], metadata["version"]


def main() -> None:
    """Read the fixture and print reproducible counts for the sharing analysis."""
    parser = argparse.ArgumentParser(description=__doc__)
    default = Path(__file__).resolve().parents[1] / "docs" / "definitions-reference.json"
    parser.add_argument("catalogue", type=Path, nargs="?", default=default)
    catalogue = json.loads(parser.parse_args().catalogue.read_text(encoding="utf-8"))
    entities = {identity(entry): entry for entry in catalogue["entities"]}
    groups = {identity(entry): entry for entry in catalogue["group_bys"]}
    joins = catalogue["joins"]
    cohorts, predicate_scopes, states = set(), set(), set()
    routes, projections, predicate_evaluations, components = (Counter() for _ in range(4))
    operations, operation_outputs, windows = Counter(), Counter(), Counter()

    for group in groups.values():
        entity = group["entity"], group["entity_version"]
        source, = group["sources"]
        events = source["events"]
        query = events.get("query", {})
        selections = query["selects"]
        keys = tuple((key["name"], selections[key["name"]]) for key in entities[entity]["keys"])
        event_types = tuple(sorted(events["event_types"]))
        source_options = canonical({key: value for key, value in query.items() if key != "selects"})
        cohort = entity, keys, event_types, source_options
        cohorts.add(cohort)
        for event_type in event_types:
            route = entity, keys, event_type, source_options
            routes[route] += 1
            projections[route, canonical(selections)] += 1
        for aggregate in group["aggregations"]:
            operation = aggregate["operation"]
            operation_windows = aggregate["windows"]
            operations[operation] += 1
            operation_outputs[operation] += len(operation_windows)
            windows.update(window["kind"] for window in operation_windows)
            where = aggregate.get("where", "")
            predicate = cohort, where
            predicate_scopes.add(predicate)
            if where:
                for event_type in event_types:
                    predicate_evaluations[event_type, source_options, where] += 1
            expression = selections[aggregate["input_column"]] if "input_column" in aggregate else None
            parameters = canonical({
                key: value
                for key, value in aggregate.items()
                if key not in ("operation", "input_column", "where", "include_current", "windows")
            })
            operand = predicate, expression, parameters
            states.add((operand, operation))
            components.update((operand, component) for component in COMPONENTS[operation])

    print(f"entities={len(entities)} group_bys={len(groups)} joins={len(joins)}")
    print(f"series={operations.total()} windows={windows.total()} historical_states={len(states)}")
    print(f"cohorts={len(cohorts)} predicate_scopes={len(predicate_scopes)}")
    for name, counts in (
        ("series_components", components),
        ("event_routes", routes),
        ("full_event_projections", projections),
        ("conditional_event_predicates", predicate_evaluations),
    ):
        print(f"{name}={counts.total()} unique={len(counts)}")
    for operation in sorted(operations):
        print(f"{operation} series={operations[operation]} windows={operation_outputs[operation]}")
    for kind, count in sorted(windows.items()):
        print(f"{kind}={count}")

    for join in joins:
        by_key = defaultdict(set)
        series = outputs = 0
        for part in join["parts"]:
            group = groups[part["group_by"], part["version"]]
            key = group["entity"], group["entity_version"], canonical(part["key_mapping"])
            for aggregate in group["aggregations"]:
                series += 1
                outputs += len(aggregate["windows"])
                by_key[key].update(
                    (window["kind"], window.get("length"), window["unit"])
                    for window in aggregate["windows"]
                )
        print(
            f"{identity(join)[0]} parts={len(join['parts'])} keys={len(by_key)} "
            f"series={series} outputs={outputs} derivations={len(join['derivations'])} "
            f"key_windows={sum(map(len, by_key.values()))} max_windows_per_key={max(map(len, by_key.values()))}"
        )


if __name__ == "__main__":
    main()
