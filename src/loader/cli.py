
import argparse
import asyncio
import sys


def main():
    parser = argparse.ArgumentParser(
        description="CSV to Iceberg Loader"
    )

    subparsers = parser.add_subparsers(
        dest="command",
        required=True,
    )

    run_parser = subparsers.add_parser(
        "run",
        help="Run the CSV to Iceberg pipeline",
    )

    run_parser.add_argument(
        "--pipeline",
        required=True,
        help="Pipeline name",
    )

    run_parser.add_argument(
        "--file",
        required=True,
        help="Source CSV file path",
    )

    args = parser.parse_args()

    if args.command == "run":
        from loader.pipeline.runner import run_pipeline

        status = asyncio.run(
            run_pipeline(
                pipeline_name=args.pipeline,
                source_path=args.file,
            )
        )

        if status == "FAILED":
            sys.exit(1)


if __name__ == "__main__":
    main()

