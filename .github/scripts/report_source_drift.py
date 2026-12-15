#!/usr/bin/env python3
"""Open one issue per new source table or column."""

import json
import os
import subprocess
import sys
from pathlib import Path

LABEL = 'source-schema-drift'


def gh(*args):
    """Run GitHub CLI against the workflow repository."""
    result = subprocess.run(
        ['gh', *args, '--repo', os.environ['GITHUB_REPOSITORY']],
        check=True, capture_output=True, text=True,
    )
    return result.stdout.strip()


def report_additions(report, run_url):
    """Keep existing issue titles stable to avoid repeat notifications."""
    additions = [('table', table) for table in report['undeclared_tables']]
    additions.extend(
        ('column', f'{table}.{column}')
        for table, columns in report['undeclared_columns'].items()
        for column in columns
    )
    if not additions:
        return

    gh(
        'label', 'create', LABEL, '--color', 'FBCA04',
        '--description', 'Upstream tables or columns absent from the dbt contract',
        '--force',
    )
    raw = gh(
        'issue', 'list', '--state', 'open', '--label', LABEL,
        '--json', 'title', '--limit', '1000',
    )
    open_titles = {issue['title'] for issue in json.loads(raw or '[]')}
    for kind, name in additions:
        title = f"[dbt-olids] Undeclared source {kind}: {report['source']}.{name}"
        if title in open_titles:
            print(f'Existing open issue: {title}')
            continue
        relation = f"{report['database']}.{report['schema']}.{name}"
        body = (
            f'`{relation}` exists upstream but is not declared under '
            f"`{report['source']}` in `models/sources.yml`.\n\n"
            f'Detected in [this workflow run]({run_url}). '
            f'The undeclared {kind} does not block the build.\n\n'
            f'Check whether to add the {kind} to the source contract. '
            'Keep this issue open while it remains undeclared to avoid repeat issues.'
        )
        gh('issue', 'create', '--title', title, '--body', body,
           '--label', LABEL, '--label', 'dbt-alert')
        open_titles.add(title)


def main():
    report = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    report_additions(report, os.environ['RUN_URL'])


if __name__ == '__main__':
    main()
