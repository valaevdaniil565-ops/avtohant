from app.collectors.tg_collector.collector import (
    history_source_for_backfill,
    should_enqueue_telegram_ingest,
)


def test_realtime_channel_posts_are_ingested_immediately():
    assert should_enqueue_telegram_ingest("source") is True
    assert should_enqueue_telegram_ingest("source_edit", edited=True) is True
    assert should_enqueue_telegram_ingest("archive_manual") is True
    assert should_enqueue_telegram_ingest("archive_manual_edit", edited=True) is True


def test_history_backfill_stays_on_daily_import():
    assert should_enqueue_telegram_ingest("backfill") is False
    assert should_enqueue_telegram_ingest("unknown") is False


def test_restart_catchup_after_last_message_is_ingested():
    catchup_source = history_source_for_backfill(last_message_id=120)
    assert catchup_source == "source"
    assert should_enqueue_telegram_ingest(catchup_source) is True
    assert history_source_for_backfill(last_message_id=0) == "backfill"
    assert history_source_for_backfill(last_message_id=120, force_from_latest=True) == "backfill"
