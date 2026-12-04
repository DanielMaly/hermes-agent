"""Budget salvage reaches the retry context through real isolated SQLite rows."""
from contextlib import closing

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_dispatch as dispatch
from hermes_cli.kanban_db_connect import connect


@pytest.mark.parametrize('failure_limit', [1, 3])
def test_partial_summary_survives_failure_transition_and_retry_context(tmp_path, failure_limit):
    with closing(connect(tmp_path / 'board.db')) as conn:
        task = kb.create_task(conn, title='partial salvage', assignee='builder')
        claimed = kb.claim_task(conn, task, claimer='test-worker')
        assert claimed is not None
        dispatch._record_task_failure(conn, task, 'budget exhausted', outcome='timed_out',
                                      failure_limit=failure_limit, end_run=True, release_claim=True,
                                      partial_summary='Root cause found; not yet verified.')
        row = conn.execute('SELECT summary FROM task_runs WHERE id=?', (claimed.current_run_id,)).fetchone()
        assert row[0] == 'Root cause found; not yet verified.'
        assert 'Root cause found; not yet verified.' in kb.build_worker_context(conn, task)
