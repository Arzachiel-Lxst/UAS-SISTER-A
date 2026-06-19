import pytest
import asyncio
from datetime import datetime
import sys
import os

# Add parent directory to path to import aggregator modules
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))

from database import Database
from models import Event


@pytest.fixture
async def db():
    """Fixture for database connection"""
    # Use test database URL
    test_db_url = "postgresql://user:pass@localhost:5432/test_db"
    db = Database(test_db_url)
    await db.connect()
    yield db
    await db.close()


@pytest.mark.asyncio
async def test_database_connection(db):
    """Test 1: Database connection and schema initialization"""
    assert db.pool is not None
    # Check if tables exist
    async with db.pool.acquire() as conn:
        # Check events table
        events_exists = await conn.fetchval("""
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_name = 'events'
            );
        """)
        assert events_exists is True
        
        # Check stats table
        stats_exists = await conn.fetchval("""
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_name = 'stats'
            );
        """)
        assert stats_exists is True


@pytest.mark.asyncio
async def test_insert_unique_event(db):
    """Test 2: Insert unique event successfully"""
    event_data = {
        "topic": "test_topic",
        "event_id": "test_event_001",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "test_source",
        "payload": {"message": "test"}
    }
    
    result = await db.insert_event(**event_data)
    assert result is True  # New event should be inserted


@pytest.mark.asyncio
async def test_duplicate_event_dedup(db):
    """Test 3: Duplicate event is detected and rejected"""
    event_data = {
        "topic": "test_topic",
        "event_id": "test_event_duplicate",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "test_source",
        "payload": {"message": "test"}
    }
    
    # First insert should succeed
    result1 = await db.insert_event(**event_data)
    assert result1 is True
    
    # Second insert should fail (duplicate)
    result2 = await db.insert_event(**event_data)
    assert result2 is False  # Duplicate should be rejected


@pytest.mark.asyncio
async def test_stats_increment(db):
    """Test 4: Statistics counters increment correctly"""
    # Get initial stats
    initial_received = await db.get_stat('received')
    initial_unique = await db.get_stat('unique_processed')
    
    # Insert a unique event
    await db.insert_event(
        topic="test_stats",
        event_id="test_stats_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"test": "data"}
    )
    
    # Check stats incremented
    new_received = await db.get_stat('received')
    new_unique = await db.get_stat('unique_processed')
    
    assert new_received == initial_received + 1
    assert new_unique == initial_unique + 1


@pytest.mark.asyncio
async def test_duplicate_counter(db):
    """Test 5: Duplicate counter increments on duplicate events"""
    initial_duplicates = await db.get_stat('duplicate_dropped')
    
    event_data = {
        "topic": "test_dup_counter",
        "event_id": "test_dup_001",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "test",
        "payload": {"test": "data"}
    }
    
    # First insert
    await db.insert_event(**event_data)
    
    # Second insert (duplicate)
    await db.insert_event(**event_data)
    
    new_duplicates = await db.get_stat('duplicate_dropped')
    assert new_duplicates == initial_duplicates + 1


@pytest.mark.asyncio
async def test_get_events(db):
    """Test 6: Retrieve events from database"""
    # Insert test events
    await db.insert_event(
        topic="test_retrieve",
        event_id="test_retrieve_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"data": "value1"}
    )
    
    await db.insert_event(
        topic="test_retrieve",
        event_id="test_retrieve_002",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"data": "value2"}
    )
    
    # Retrieve events
    events = await db.get_events(topic="test_retrieve", limit=10)
    
    assert len(events) >= 2
    assert all(e['topic'] == 'test_retrieve' for e in events)


@pytest.mark.asyncio
async def test_get_events_no_filter(db):
    """Test 7: Retrieve all events without topic filter"""
    events = await db.get_events(limit=10)
    assert isinstance(events, list)


@pytest.mark.asyncio
async def test_get_topics(db):
    """Test 8: Retrieve list of unique topics"""
    # Insert events with different topics
    await db.insert_event(
        topic="topic_a",
        event_id="topic_a_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"test": "data"}
    )
    
    await db.insert_event(
        topic="topic_b",
        event_id="topic_b_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"test": "data"}
    )
    
    topics = await db.get_topics()
    assert isinstance(topics, list)
    assert "topic_a" in topics
    assert "topic_b" in topics


@pytest.mark.asyncio
async def test_concurrent_inserts(db):
    """Test 9: Concurrent inserts handle race conditions correctly"""
    async def insert_event(event_id):
        try:
            await db.insert_event(
                topic="concurrent_test",
                event_id=event_id,
                timestamp=datetime.utcnow().isoformat(),
                source="test",
                payload={"test": "data"}
            )
            return True
        except Exception as e:
            print(f"Error: {e}")
            return False
    
    # Insert same event concurrently (should only succeed once)
    tasks = [insert_event("concurrent_event_001") for _ in range(5)]
    results = await asyncio.gather(*tasks)
    
    # Count successful inserts
    success_count = sum(results)
    assert success_count == 1  # Only one should succeed due to unique constraint


@pytest.mark.asyncio
async def test_batch_unique_events(db):
    """Test 10: Insert multiple unique events in sequence"""
    event_ids = [f"batch_event_{i:03d}" for i in range(10)]
    
    for event_id in event_ids:
        result = await db.insert_event(
            topic="batch_test",
            event_id=event_id,
            timestamp=datetime.utcnow().isoformat(),
            source="test",
            payload={"index": event_id}
        )
        assert result is True
    
    # Verify all events were inserted
    events = await db.get_events(topic="batch_test", limit=20)
    assert len(events) >= 10


@pytest.mark.asyncio
async def test_get_all_stats(db):
    """Test 11: Retrieve all statistics at once"""
    stats = await db.get_all_stats()
    
    assert isinstance(stats, dict)
    assert 'received' in stats
    assert 'unique_processed' in stats
    assert 'duplicate_dropped' in stats


@pytest.mark.asyncio
async def test_event_model_validation():
    """Test 12: Event model validation"""
    # Valid event
    event = Event(
        topic="test_topic",
        event_id="test_id",
        timestamp="2024-01-01T00:00:00",
        source="test_source",
        payload={"key": "value"}
    )
    assert event.topic == "test_topic"
    assert event.event_id == "test_id"
    
    # Event with auto-generated timestamp
    event_auto = Event(
        topic="test_topic",
        event_id="test_id_2"
    )
    assert event_auto.timestamp is not None


@pytest.mark.asyncio
async def test_different_topics_dedup(db):
    """Test 13: Deduplication works across different topics"""
    # Same event_id but different topics should both succeed
    result1 = await db.insert_event(
        topic="topic_x",
        event_id="shared_event_id",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"test": "data"}
    )
    
    result2 = await db.insert_event(
        topic="topic_y",
        event_id="shared_event_id",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"test": "data"}
    )
    
    assert result1 is True
    assert result2 is True  # Different topic, same event_id is allowed


@pytest.mark.asyncio
async def test_empty_payload(db):
    """Test 14: Event with empty payload"""
    result = await db.insert_event(
        topic="empty_payload",
        event_id="empty_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={}
    )
    assert result is True


@pytest.mark.asyncio
async def test_large_payload(db):
    """Test 15: Event with large payload"""
    large_payload = {"data": "x" * 10000}  # 10KB payload
    
    result = await db.insert_event(
        topic="large_payload",
        event_id="large_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload=large_payload
    )
    assert result is True


@pytest.mark.asyncio
async def test_special_characters_in_topic(db):
    """Test 16: Topic with special characters"""
    result = await db.insert_event(
        topic="test_topic-with.special/chars",
        event_id="special_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"test": "data"}
    )
    assert result is True


@pytest.mark.asyncio
async def test_transaction_atomicity(db):
    """Test 17: Verify transaction atomicity - stats update with event insert"""
    initial_received = await db.get_stat('received')
    initial_unique = await db.get_stat('unique_processed')
    
    # Insert event - should increment both stats atomically
    await db.insert_event(
        topic="atomic_test",
        event_id="atomic_001",
        timestamp=datetime.utcnow().isoformat(),
        source="test",
        payload={"test": "data"}
    )
    
    # Both stats should be incremented
    new_received = await db.get_stat('received')
    new_unique = await db.get_stat('unique_processed')
    
    assert new_received == initial_received + 1
    assert new_unique == initial_unique + 1


@pytest.mark.asyncio
async def test_persistence_dedup_after_reconnect(db):
    """Test 18: Verify deduplication persists after database reconnection (simulating container restart)"""
    # Insert an event
    event_data = {
        "topic": "persistence_test",
        "event_id": "persist_event_001",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "test",
        "payload": {"message": "persistence test"}
    }
    
    result1 = await db.insert_event(**event_data)
    assert result1 is True  # First insert should succeed
    
    # Close and reopen connection (simulating container restart)
    await db.close()
    await db.connect()
    
    # Try to insert the same event again - should be detected as duplicate
    result2 = await db.insert_event(**event_data)
    assert result2 is False  # Should be rejected as duplicate
    
    # Verify the event still exists in database
    events = await db.get_events(topic="persistence_test", limit=10)
    assert len(events) >= 1
    assert any(e['event_id'] == 'persist_event_001' for e in events)


@pytest.mark.asyncio
async def test_stats_persistence_after_reconnect(db):
    """Test 19: Verify statistics persist after database reconnection"""
    # Get initial stats
    initial_stats = await db.get_all_stats()
    
    # Insert some events
    for i in range(5):
        await db.insert_event(
            topic="stats_persist",
            event_id=f"stats_persist_{i}",
            timestamp=datetime.utcnow().isoformat(),
            source="test",
            payload={"index": i}
        )
    
    # Close and reopen connection
    await db.close()
    await db.connect()
    
    # Stats should be preserved
    new_stats = await db.get_all_stats()
    assert new_stats['received'] == initial_stats['received'] + 5
    assert new_stats['unique_processed'] == initial_stats['unique_processed'] + 5


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
