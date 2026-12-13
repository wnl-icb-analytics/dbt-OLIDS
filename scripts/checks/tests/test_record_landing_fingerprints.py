"""Check the scope of fingerprint history and retries."""

import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, call


CHECKS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CHECKS_DIR))

from check_source_watermarks import SNAPSHOT_TABLES  # noqa: E402
from compare_sources_to_information_schema import parse_sources  # noqa: E402
from record_landing_fingerprints import fingerprint_select, record_fingerprints  # noqa: E402


class LandingFingerprintTests(unittest.TestCase):
    def test_snapshot_dimensions_follow_the_declared_feed(self):
        _, _, sources = parse_sources()
        observation = fingerprint_select('TEST', 'OBSERVATION', sources['OBSERVATION'])
        self.assertIn('publisher_organisation_code AS practice_code', observation)
        self.assertIn('source_extraction_date AS source_extraction_date', observation)
        self.assertIn('HASH_AGG(id)', observation)
        self.assertIn('HASH_AGG(* EXCLUDE lds_transform_datetime)', observation)

        person = fingerprint_select('TEST', 'PERSON', sources['PERSON'])
        self.assertIn('NULL::VARCHAR AS practice_code', person)
        link = fingerprint_select('TEST', 'PATIENT_PERSON', sources['PATIENT_PERSON'])
        self.assertIn('NULL::TIMESTAMP_NTZ AS source_extraction_date', link)

    def test_replay_replaces_only_the_same_attempt(self):
        cur = Mock(rowcount=42)
        groups = record_fingerprints(cur, 'TEST', '123', 2)
        self.assertEqual(groups, 42)
        begin, delete, insert, commit = cur.execute.call_args_list[-4:]
        self.assertEqual(begin, call('BEGIN'))
        self.assertIn('DELETE FROM "TEST"."AUDIT"."LANDING_FINGERPRINT_HISTORY"', delete.args[0])
        self.assertIn('pipeline_name = %s AND run_id = %s AND run_attempt = %s', delete.args[0])
        self.assertEqual(delete.args[1], ('dbt-olids', '123', 2))
        self.assertEqual(insert.args[1], delete.args[1])
        for table in SNAPSHOT_TABLES:
            self.assertEqual(insert.args[0].count(f'FROM "TEST"."LANDING"."{table}"'), 1)
        self.assertEqual(commit, call('COMMIT'))

    def test_failed_insert_preserves_previous_history(self):
        def fail_insert(sql, *args):
            if sql.strip().startswith('INSERT'):
                raise RuntimeError('insert failed')

        cur = Mock()
        cur.execute.side_effect = fail_insert
        with self.assertRaisesRegex(RuntimeError, 'insert failed'):
            record_fingerprints(cur, 'TEST', '123', 2)
        cur.execute.assert_called_with('ROLLBACK')


if __name__ == '__main__':
    unittest.main()
