from datetime import date


def write_rejected_rows(
    bad_df,
    pipeline_name: str,
    run_id: str,
    rejected_base_path: str,
) -> str:
    """
    Save rejected rows as CSV in the raw-zone rejected folder.

    Original CSV values and reject_reason are preserved.
    """

    today = date.today().isoformat()

    output_path = (
        f"{rejected_base_path.rstrip('/')}/"
        f"{pipeline_name}/{today}/{run_id}"
    )

    (
        bad_df.write
        .mode("overwrite")
        .option("header", True)
        .csv(output_path)
    )

    return output_path
