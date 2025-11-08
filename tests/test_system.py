import pytest
from sqlalchemy import create_engine, text
from app.config import settings

@pytest.fixture(scope="session")
def db_engine():
    # Connect to the test database
    engine = create_engine(settings.DATABASE_URL)
    yield engine
    engine.dispose()

def test_deduplication_integrity(db_engine):
    """
    This test should be run AFTER running the client_simulator.py.
    It connects to the database and verifies the outcome.
    """
    with db_engine.connect() as connection:
        # Generate the expected hash for the known duplicate event
        from app.deduplicator import EventDeduplicator
        from tests.client_simulator import DUPLICATE_EVENT

        expected_hash = EventDeduplicator.generate_hash(DUPLICATE_EVENT)

        # Query the database for count of this specific event hash
        result = connection.execute(
            text("SELECT COUNT(*) FROM processed_events WHERE event_hash = :hash"),
            {"hash": expected_hash}
        ).scalar_one()

        # The core assertion: despite hundreds of attempts, it should only be in the DB ONCE.
        assert result == 1, f"Expected exactly 1 entry for the event, but found {result}!"
        print(f"\nSUCCESS: Event with hash {expected_hash[:10]}... was processed exactly once.")