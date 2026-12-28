"""Run with python -m lotad.benchmark; offline commands never load production services."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from dotenv import load_dotenv

from lotad.benchmark.models import Matrix, SeverityWeights, read_dataset, variants
from lotad.benchmark.runner import plan, run, write_json


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ["plan", "run"]:
        p = commands.add_parser(name)
        p.add_argument("--dataset", type=Path, default=Path("benchmarks/ingestion/cases.json"))
        p.add_argument("--matrix", type=Path, default=Path("benchmarks/ingestion/matrix.json"))
        p.add_argument("--model", action="append")
        p.add_argument("--effort", action="append")
        p.add_argument("--prompt", action="append")
        p.add_argument("--arm", choices=["rules", "feedback"], action="append")
        p.add_argument("--case-id", action="append")
        p.add_argument("--limit", type=int)
        p.add_argument("--max-output-tokens", type=int)
        if name == "run":
            p.add_argument("--out", type=Path, required=True)
            p.add_argument("--budget-usd", type=float, required=True)
            p.add_argument("--env-file", type=Path)
            p.add_argument(
                "--retry-rate-limited",
                action="store_true",
                help="Explicitly retry journaled 429s once; never retry uncertain calls",
            )
    p = commands.add_parser("capture", help="SELECT selected tasks in a read-only transaction")
    p.add_argument("--selection", type=Path, required=True)
    p.add_argument("--env-file", type=Path)
    p.add_argument("--out", type=Path, required=True)
    for name in ["freeze", "review"]:
        p = commands.add_parser(name)
        p.add_argument("--dataset", type=Path, required=True)
        p.add_argument("--out", type=Path, required=True)
    p = commands.add_parser("verify", help="Read-only TouhouDB evidence for label review")
    p.add_argument("--dataset", type=Path, required=True)
    p.add_argument("--queries", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p = commands.add_parser(
        "with-comments", help="Build a separate frozen-comments input condition"
    )
    p.add_argument("--dataset", type=Path, required=True)
    p.add_argument("--supplement", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p = commands.add_parser("demo", help="Create an explicitly synthetic report preview offline")
    p.add_argument("--dataset", type=Path, default=Path("benchmarks/ingestion/cases.json"))
    p.add_argument("--out", type=Path, required=True)
    p = commands.add_parser("report")
    p.add_argument("--run-dir", type=Path, required=True)
    p.add_argument(
        "--compare-run-dir",
        type=Path,
        action="append",
        help="Compare saved runs with identical source evidence; may be repeated",
    )
    p.add_argument(
        "--dataset", type=Path, help="Optional revised labels, identical source evidence"
    )
    p.add_argument("--out", type=Path, required=True)
    p.add_argument(
        "--weights", type=Path, help="JSON severity penalty overrides; omitted keys use defaults"
    )
    args = parser.parse_args()
    if getattr(args, "env_file", None):
        if not args.env_file.is_file():
            parser.error("Environment file does not exist")
        load_dotenv(args.env_file, override=False)
    try:
        if args.command == "capture":
            from lotad.benchmark.capture import capture

            dataset = capture(json.loads(args.selection.read_text()))
            write_json(args.out, dataset.model_dump(mode="json"))
        elif args.command == "freeze":
            from lotad.benchmark.capture import freeze

            dataset = asyncio.run(freeze(read_dataset(args.dataset)))
            write_json(args.out, dataset.model_dump(mode="json"))
        elif args.command == "review":
            from lotad.benchmark.report import review

            review(read_dataset(args.dataset), args.out)
        elif args.command == "with-comments":
            from lotad.benchmark.context import CommentSupplement, with_comments

            if args.out.resolve() in {args.dataset.resolve(), args.supplement.resolve()}:
                raise ValueError("Comments condition must use a separate output file")
            dataset = with_comments(
                read_dataset(args.dataset),
                CommentSupplement.model_validate_json(args.supplement.read_text()),
            )
            write_json(args.out, dataset.model_dump(mode="json"))
        elif args.command == "verify":
            from lotad.benchmark.verification import collect

            asyncio.run(
                collect(read_dataset(args.dataset), json.loads(args.queries.read_text()), args.out)
            )
        elif args.command == "demo":
            from lotad.benchmark.demo import make_demo

            make_demo(read_dataset(args.dataset), args.out)
        elif args.command == "report":
            from lotad.benchmark.report import report

            report(
                args.run_dir,
                args.out,
                read_dataset(args.dataset) if args.dataset else None,
                weights=SeverityWeights.model_validate_json(args.weights.read_text())
                if args.weights
                else None,
                compare_directories=args.compare_run_dir,
            )
        else:
            dataset = read_dataset(args.dataset)
            matrix_data = json.loads(args.matrix.read_text())
            if args.max_output_tokens is not None:
                matrix_data["max_output_tokens"] = args.max_output_tokens
            matrix = Matrix.model_validate(matrix_data)
            if args.case_id:
                missing = set(args.case_id) - {c.id for c in dataset.cases}
                if missing:
                    raise ValueError(f"Unknown cases: {sorted(missing)}")
                dataset.cases = [c for c in dataset.cases if c.id in args.case_id]
            if args.limit is not None:
                if args.limit < 1:
                    raise ValueError("Limit must be positive")
                dataset.cases = dataset.cases[: args.limit]
            selected = [
                v
                for v in variants(matrix)
                if (not args.model or v.model.name in args.model)
                and (not args.effort or v.effort in args.effort)
                and (not args.prompt or v.prompt in args.prompt)
                and (not args.arm or ("feedback" if v.feedback else "rules") in args.arm)
            ]
            if not selected:
                raise ValueError("No model configurations match the filters")
            if args.command == "plan":
                result = plan(dataset, matrix, selected)
            else:
                if not 0 < args.budget_usd < float("inf"):
                    raise ValueError("Budget must be finite and positive")
                result = asyncio.run(
                    run(
                        dataset,
                        matrix,
                        selected,
                        args.out,
                        args.budget_usd,
                        args.retry_rate_limited,
                    )
                )
            print(json.dumps(result, indent=2))
            if args.command == "run" and result.get("stopped"):
                raise SystemExit(1)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
