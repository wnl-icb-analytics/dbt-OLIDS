"""Record aggregate fingerprints of a verified OLIDS landing snapshot."""

import sys
from contextlib import closing

from audit_history import PIPELINE_NAME, quote_identifier, relation
from check_source_watermarks import LANDING_SCHEMA, SNAPSHOT_TABLES
from compare_sources_to_information_schema import parse_sources
from snowflake_env import get_connection, load_env


HISTORY_TABLE = 'LANDING_FINGERPRINT_HISTORY'


def fingerprint_select(database, table, columns):
    """Keep missing grouping fields null for feeds that do not supply them."""
    practice = (
        'publisher_organisation_code'
        if 'PUBLISHER_ORGANISATION_CODE' in columns else 'NULL::VARCHAR'
    )
    extraction = (
        'source_extraction_date'
        if 'SOURCE_EXTRACTION_DATE' in columns else 'NULL::TIMESTAMP_NTZ'
    )
    landing = '.'.join(map(quote_identifier, (database, LANDING_SCHEMA, table)))
    # The transform timestamp changes across the whole supplier snapshot.
    return f"""
        SELECT '{table}' AS table_name,
               lds_source_dataset,
               {practice} AS practice_code,
               {extraction} AS source_extraction_date,
               MIN(lds_transform_datetime) AS first_transform_at,
               MAX(lds_transform_datetime) AS last_transform_at,
               COUNT(*) AS row_count,
               COALESCE(COUNT_IF(lds_is_deleted), 0) AS deleted_rows,
               HASH_AGG(id) AS id_hash,
               HASH_AGG(* EXCLUDE lds_transform_datetime) AS content_hash
        FROM {landing}
        GROUP BY 1, 2, 3, 4
    """


def record_fingerprints(cur, database, run_id, run_attempt):
    """Replace only this attempt, independently of the build's success record."""
    _, _, sources = parse_sources()
    snapshots = '\nUNION ALL\n'.join(
        fingerprint_select(database, table, sources[table])
        for table in SNAPSHOT_TABLES
    )
    history = relation(database, HISTORY_TABLE)
    key = (PIPELINE_NAME, run_id, run_attempt)
    cur.execute("ALTER SESSION SET QUERY_TAG = 'dbt_olids_landing_fingerprints'")
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {history} (
            pipeline_name VARCHAR NOT NULL,
            run_id VARCHAR NOT NULL,
            run_attempt NUMBER NOT NULL,
            table_name VARCHAR NOT NULL,
            lds_source_dataset VARCHAR,
            practice_code VARCHAR,
            source_extraction_date TIMESTAMP_NTZ,
            first_transform_at TIMESTAMP_LTZ,
            last_transform_at TIMESTAMP_LTZ,
            row_count NUMBER NOT NULL,
            deleted_rows NUMBER NOT NULL,
            id_hash NUMBER NOT NULL,
            content_hash NUMBER NOT NULL,
            recorded_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
        )
    """)
    cur.execute('BEGIN')
    try:
        cur.execute(
            f'DELETE FROM {history} '
            'WHERE pipeline_name = %s AND run_id = %s AND run_attempt = %s',
            key,
        )
        cur.execute(f"""
            INSERT INTO {history} (
                pipeline_name, run_id, run_attempt, table_name, lds_source_dataset,
                practice_code, source_extraction_date, first_transform_at,
                last_transform_at, row_count, deleted_rows, id_hash, content_hash
            )
            SELECT %s, %s, %s, snapshot.*
            FROM ({snapshots}) AS snapshot
        """, key)
        groups = cur.rowcount
        cur.execute('COMMIT')
        return groups
    except Exception:
        cur.execute('ROLLBACK')
        raise


def main():
    env = load_env()
    with closing(get_connection(env)) as conn, closing(conn.cursor()) as cur:
        groups = record_fingerprints(
            cur, env['SNOWFLAKE_TARGET_DATABASE'],
            env['GITHUB_RUN_ID'], int(env['GITHUB_RUN_ATTEMPT']),
        )
    print(f'Recorded {groups} landing fingerprint groups.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        # Connector messages can include data values. Keep them out of Actions.
        print(
            f'::warning::Landing fingerprints unavailable ({type(exc).__name__}, '
            f'query {getattr(exc, "sfqid", None)}).'
        )
        sys.exit(1)
