from app.collectors.tg_collector.collector import should_enqueue_db_ingest


def test_backfill_is_ingested_via_db_jobs():
    assert should_enqueue_db_ingest(ingest_via_db_jobs=True, source="backfill", edited=False) is True


def test_realtime_source_is_ingested_via_db_jobs():
    assert should_enqueue_db_ingest(ingest_via_db_jobs=True, source="source", edited=False) is True


def test_archive_manual_is_ingested_via_db_jobs():
    assert should_enqueue_db_ingest(ingest_via_db_jobs=True, source="archive_manual", edited=False) is True


def test_edits_are_ingested_via_db_jobs():
    assert should_enqueue_db_ingest(ingest_via_db_jobs=True, source="source", edited=True) is True
    assert should_enqueue_db_ingest(ingest_via_db_jobs=True, source="source_edit", edited=False) is True
    assert should_enqueue_db_ingest(ingest_via_db_jobs=True, source="archive_manual_edit", edited=False) is True
    assert should_enqueue_db_ingest(ingest_via_db_jobs=False, source="backfill", edited=False) is False
