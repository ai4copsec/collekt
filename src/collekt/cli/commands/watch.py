"""`collekt watch` — poll one region and time interval for newly available data."""

from __future__ import annotations

import argparse
from pathlib import Path

from rich.console import Console
from rich.table import Table

from collekt.cli.commands.region import add_region_arguments, build_region
from collekt.core.changes import Changes
from collekt.core.datasets import DatasetConfig
from collekt.core.reporting import CliReporter
from collekt.core.request import Request
from collekt.core.watch import Watch


def register(subparsers: argparse._SubParsersAction) -> None:
    """Register the ``watch`` subcommand and its ``create``/``poll``/``show``/``list`` actions."""
    parser = subparsers.add_parser("watch", help="Poll a region and time interval for newly available data")
    actions = parser.add_subparsers(dest="watch_command", required=True)

    create = actions.add_parser("create", help="Create a watch and print its handle")
    add_region_arguments(create)
    create.add_argument("--start", help="Start date/datetime, or 'now'; defaults to the current UTC day")
    create.add_argument("--end", help="End date/datetime, or 'now' to grow with every poll; defaults to the start day")
    create.add_argument("--dataset-config", type=Path, required=True, help="YAML file with a DatasetConfig list")
    create.add_argument("--conf-dir", type=Path, help="Configuration directory extending the bundled catalog")
    create.add_argument("--name", help="Handle of the watch; derived from the request if omitted")
    create.add_argument("--batch-days", type=int, help="Maximum UTC calendar days per retrieval group")

    poll = actions.add_parser("poll", help="Collect the watched interval once and report what is new")
    poll.add_argument("handle")
    poll.add_argument("--no-cache", action="store_true", help="Collect everything again instead of reusing data")

    show = actions.add_parser("show", help="Show what changed over the polls of a watch")
    show.add_argument("handle")
    show.add_argument("--since", help="Only count polls after this date/datetime")

    actions.add_parser("list", help="List the watches under the output directory")

    for action in (create, poll, show, actions.choices["list"]):
        action.add_argument("--output-dir", type=Path, required=True, help="Root directory of collections")
    parser.set_defaults(handler=execute)


def execute(args: argparse.Namespace, console: Console) -> int:
    """Run the selected ``watch`` action."""
    handlers = {"create": _create, "poll": _poll, "show": _show, "list": _list}
    return handlers[args.watch_command](args, console)


def _create(args: argparse.Namespace, console: Console) -> int:
    watch = Watch.create(
        Request(region=build_region(args), start=args.start, end=args.end),
        DatasetConfig.from_yaml(args.dataset_config),
        args.output_dir,
        name=args.name,
        conf_dir=args.conf_dir,
        batch_days=args.batch_days,
    )
    console.print(watch.handle, highlight=False)
    return 0


def _poll(args: argparse.Namespace, console: Console) -> int:
    reporter = CliReporter(console)
    watch = Watch.open(args.handle, args.output_dir)
    result = watch.poll(use_cache=not args.no_cache, progress=reporter.progress)
    reporter.warnings(result.results)
    reporter.summary(
        result.summary, result.output_dir, result.manifest_path, title=f"watch {watch.handle}", changes=result.changes
    )
    _render_changes(console, result.changes)
    return 0


def _show(args: argparse.Namespace, console: Console) -> int:
    watch = Watch.open(args.handle, args.output_dir)
    _render_changes(console, watch.changes(since=args.since))
    return 0


def _list(args: argparse.Namespace, console: Console) -> int:
    table = Table(title="collekt watches")
    for column in ("Handle", "Region", "Start", "End", "Last poll", "Outputs"):
        table.add_column(column)
    for watch in Watch.list(args.output_dir):
        request = watch.request
        region = request.region
        try:
            history = watch.history
        except ValueError:
            history = None
        last = history[-1] if history else None
        outputs = str(last["summary"]["downloaded"] + last["summary"]["reused"]) if last else ""
        table.add_row(
            watch.handle,
            f"{region.west}, {region.east}, {region.south}, {region.north}",
            str(request.start),
            str(request.end),
            "unreadable history" if history is None else (last["run_at"] if last else "never"),
            outputs,
        )
    console.print(table)
    return 0


def _render_changes(console: Console, changes: Changes) -> None:
    table = Table(title="changes")
    for column in ("Change", "Source", "Key", "Path"):
        table.add_column(column)
    for kind in ("added", "updated", "removed"):
        for change in getattr(changes, kind):
            table.add_row(kind, change.source, change.key, change.path or "")
    console.print(table)
