"""CLI for reproducible local model comparisons."""

from pathlib import Path

from mao import capability
from mao.capability_cases import CASES
from mao.cli.common import _routing_file
from mao.orchestration.schema import require
from mao.orchestration.routing import EFFORTS


def add_parsers(sub, common):
    parser = sub.add_parser("capability", parents=[common], help="Run and compare exact-graded capability trials.")
    actions = parser.add_subparsers(dest="action", required=True)
    suite = actions.add_parser("suite", parents=[common], allow_abbrev=False,
                               help="Generate a bounded suite without launching workers.")
    selection = suite.add_mutually_exclusive_group(required=True)
    selection.add_argument("--agent", action="append", choices=tuple(EFFORTS),
                           help="Compare CLI defaults. Repeat once per adapter.")
    selection.add_argument("--target", nargs=4, action="append", metavar=("UNIT", "ADAPTER", "MODEL", "EFFORT"),
                           help="Pin a unit and model. Repeat to compare models or effort tiers.")
    suite.add_argument("--case", action="append", choices=tuple(CASES), dest="cases",
                       help="Repeat for multiple cases. Defaults to all cases.")
    suite.add_argument("--repetitions", type=int, default=1)
    suite.add_argument("--timeout", type=int, default=120)
    suite.add_argument("--engineering-seed", type=int, help="Generate three report-only engineering exercises.")
    suite.add_argument("--pool", nargs=3, action="append", metavar=("NAME", "LANES", "UNIT_LIST"),
                       help="Bound parallel trials. List comma-separated units. Omit for serial execution.")
    suite.add_argument("--meter", action="store_true", help="Request structured CLI usage when available.")
    for action, description in (
        ("run", "Run or resume a suite in a dedicated output directory."),
        ("matrix", "Read the recorded comparison without calling models."),
        ("export", "Export first-trial quality evidence for pinned, registered local units."),
    ):
        command = actions.add_parser(action, parents=[common], allow_abbrev=False, help=description)
        command.add_argument("--output-dir", required=True, type=Path)
        if action == "run":
            command.add_argument("--suite", required=True)
            command.add_argument("--execute", action="store_true", help="Authorize the full worker launch budget.")


def handle(args, state_dir):
    if args.action == "suite":
        pools = {}
        for name, lanes, units in args.pool or []:
            require(name not in pools and lanes in tuple("12345678"), "Expected unique pool and 1..8 lanes")
            pools[name] = {"lanes": int(lanes), "units": units.split(",")}
        cases = args.cases or ([] if args.engineering_seed is not None else list(CASES))
        return capability.make_suite(args.agent or [], cases, args.repetitions, args.timeout, pinned=args.target or [],
                                     seed=args.engineering_seed, pools=pools, meter=args.meter)
    if args.action == "run":
        return capability.run(_routing_file(args.suite), args.output_dir, execute=args.execute)
    if args.action == "export":
        return capability.export(args.output_dir, state_dir)
    report = capability.read_report(args.output_dir)
    return {key: value for key, value in report.items() if key != "rows"}
