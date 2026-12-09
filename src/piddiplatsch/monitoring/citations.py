"""Read cached citation and dataset refresh counts without rescanning the catalog."""


def citation_status(connection, project=None):
    tables = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('citations','citation_work')"
        )
    }
    result = dict(
        available="citations" in tables,
        cached_records=None,
        matched_datasets=None,
        pending_datasets=None,
        up_to_date_datasets=None,
    )
    if not result["available"]:
        return result
    result["cached_records"] = connection.execute(
        "SELECT COUNT(*) FROM citations WHERE (? IS NULL OR lower(project_id)=lower(?))",
        (project, project),
    ).fetchone()[0]
    if "citation_work" in tables:
        matched, up_to_date = connection.execute(
            "SELECT COUNT(*),COALESCE(SUM(applied_doi IS doi_url AND work_id IS NULL),0) "
            "FROM citation_work WHERE (? IS NULL OR lower(project)=lower(?))",
            (project, project),
        ).fetchone()
        result.update(
            matched_datasets=matched,
            up_to_date_datasets=up_to_date,
            pending_datasets=matched - up_to_date,
        )
    return result
