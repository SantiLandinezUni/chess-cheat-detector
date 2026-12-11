"""Fair-Play Review: the "Integrity-as-a-Service" product prototype of report section 7.4.

An organiser or arbiter uploads an event's PGN and gets a ranked review queue. Pure Python at run
time (no Spark, Kafka or PostgreSQL): parsing comes from src/ingestion/parse_games.py and scoring from
src/streaming/scorer.py, driven offline. Start with `python -m product` (http://127.0.0.1:8000).
"""
