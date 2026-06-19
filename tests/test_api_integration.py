import pytest
import httpx
import asyncio
from datetime import datetime
import sys
import os

# Test configuration
BASE_URL = os.getenv("TEST_BASE_URL", "http://localhost:8080")


@pytest.mark.asyncio
async def test_health_endpoint():
    """Test 1: Health check endpoint responds correctly"""
    async with httpx.AsyncClient() as client:
        response = await client.get(f"{BASE_URL}/health", timeout=5.0)
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert "service" in data


@pytest.mark.asyncio
async def test_publish_single_event():
    """Test 2: Publish single event via API"""
    async with httpx.AsyncClient() as client:
        event = {
            "topic": "integration_test",
            "event_id": f"integration_event_{datetime.utcnow().timestamp()}",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "integration_test",
            "payload": {"message": "integration test"}
        }
        
        response = await client.post(
            f"{BASE_URL}/publish",
            json=event,
            timeout=10.0
        )
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "accepted"
        assert data["topic"] == event["topic"]
        assert data["event_id"] == event["event_id"]


@pytest.mark.asyncio
async def test_publish_duplicate_event():
    """Test 3: Duplicate event is rejected via API"""
    async with httpx.AsyncClient() as client:
        event_id = f"dup_integration_{datetime.utcnow().timestamp()}"
        event = {
            "topic": "integration_dup_test",
            "event_id": event_id,
            "timestamp": datetime.utcnow().isoformat(),
            "source": "integration_test",
            "payload": {"message": "duplicate test"}
        }
        
        # First publish should succeed
        response1 = await client.post(
            f"{BASE_URL}/publish",
            json=event,
            timeout=10.0
        )
        assert response1.status_code == 200
        assert response1.json()["status"] == "accepted"
        
        # Second publish should be rejected as duplicate
        response2 = await client.post(
            f"{BASE_URL}/publish",
            json=event,
            timeout=10.0
        )
        assert response2.status_code == 200
        assert response2.json()["status"] == "duplicate"


@pytest.mark.asyncio
async def test_publish_batch_events():
    """Test 4: Publish batch of events via API"""
    async with httpx.AsyncClient() as client:
        events = []
        for i in range(5):
            events.append({
                "topic": "batch_integration_test",
                "event_id": f"batch_event_{i}_{datetime.utcnow().timestamp()}",
                "timestamp": datetime.utcnow().isoformat(),
                "source": "integration_test",
                "payload": {"index": i}
            })
        
        response = await client.post(
            f"{BASE_URL}/publish/batch",
            json={"events": events},
            timeout=10.0
        )
        assert response.status_code == 200
        data = response.json()
        assert data["total"] == 5
        assert data["accepted"] == 5
        assert data["duplicate"] == 0
        assert data["error"] == 0


@pytest.mark.asyncio
async def test_get_events_endpoint():
    """Test 5: Get events via API"""
    async with httpx.AsyncClient() as client:
        # First publish an event
        event = {
            "topic": "get_events_test",
            "event_id": f"get_event_{datetime.utcnow().timestamp()}",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "integration_test",
            "payload": {"message": "get events test"}
        }
        await client.post(f"{BASE_URL}/publish", json=event, timeout=10.0)
        
        # Get events by topic
        response = await client.get(
            f"{BASE_URL}/events?topic=get_events_test",
            timeout=5.0
        )
        assert response.status_code == 200
        data = response.json()
        assert "count" in data
        assert "events" in data
        assert isinstance(data["events"], list)


@pytest.mark.asyncio
async def test_get_stats_endpoint():
    """Test 6: Get stats via API"""
    async with httpx.AsyncClient() as client:
        response = await client.get(f"{BASE_URL}/stats", timeout=5.0)
        assert response.status_code == 200
        data = response.json()
        assert "received" in data
        assert "unique_processed" in data
        assert "duplicate_dropped" in data
        assert "topics" in data
        assert "uptime_seconds" in data
        assert isinstance(data["topics"], list)


@pytest.mark.asyncio
async def test_stats_consistency_after_operations():
    """Test 7: Stats remain consistent after multiple operations"""
    async with httpx.AsyncClient() as client:
        # Get initial stats
        initial_stats = await client.get(f"{BASE_URL}/stats", timeout=5.0)
        initial = initial_stats.json()
        
        # Publish 3 unique events
        for i in range(3):
            event = {
                "topic": "consistency_test",
                "event_id": f"consistency_{i}_{datetime.utcnow().timestamp()}",
                "timestamp": datetime.utcnow().isoformat(),
                "source": "integration_test",
                "payload": {"index": i}
            }
            await client.post(f"{BASE_URL}/publish", json=event, timeout=10.0)
        
        # Publish 1 duplicate
        duplicate_event = {
            "topic": "consistency_test",
            "event_id": f"consistency_0_{datetime.utcnow().timestamp()}",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "integration_test",
            "payload": {"index": 0}
        }
        await client.post(f"{BASE_URL}/publish", json=duplicate_event, timeout=10.0)
        
        # Get final stats
        final_stats = await client.get(f"{BASE_URL}/stats", timeout=5.0)
        final = final_stats.json()
        
        # Verify stats incremented correctly
        assert final["received"] == initial["received"] + 4
        assert final["unique_processed"] == initial["unique_processed"] + 3
        assert final["duplicate_dropped"] == initial["duplicate_dropped"] + 1


@pytest.mark.asyncio
async def test_concurrent_api_requests():
    """Test 8: Concurrent API requests handle correctly"""
    async def publish_event(event_id):
        async with httpx.AsyncClient() as client:
            event = {
                "topic": "concurrent_api_test",
                "event_id": event_id,
                "timestamp": datetime.utcnow().isoformat(),
                "source": "integration_test",
                "payload": {"test": "data"}
            }
            try:
                response = await client.post(
                    f"{BASE_URL}/publish",
                    json=event,
                    timeout=10.0
                )
                return response.status_code == 200
            except Exception:
                return False
    
    # Publish same event concurrently (should only succeed once)
    event_id = f"concurrent_api_{datetime.utcnow().timestamp()}"
    tasks = [publish_event(event_id) for _ in range(5)]
    results = await asyncio.gather(*tasks)
    
    # All requests should complete successfully
    assert all(results)
    
    # Verify only one was accepted
    async with httpx.AsyncClient() as client:
        events_response = await client.get(
            f"{BASE_URL}/events?topic=concurrent_api_test",
            timeout=5.0
        )
        events = events_response.json()["events"]
        matching_events = [e for e in events if e["event_id"] == event_id]
        assert len(matching_events) == 1


@pytest.mark.asyncio
async def test_invalid_event_schema():
    """Test 9: Invalid event schema is rejected"""
    async with httpx.AsyncClient() as client:
        # Missing required field
        invalid_event = {
            "topic": "invalid_test",
            # Missing event_id
            "timestamp": datetime.utcnow().isoformat(),
            "source": "integration_test",
            "payload": {}
        }
        
        response = await client.post(
            f"{BASE_URL}/publish",
            json=invalid_event,
            timeout=10.0
        )
        # Should return 422 (Unprocessable Entity) for validation error
        assert response.status_code == 422


@pytest.mark.asyncio
async def test_empty_payload():
    """Test 10: Event with empty payload is accepted"""
    async with httpx.AsyncClient() as client:
        event = {
            "topic": "empty_payload_test",
            "event_id": f"empty_payload_{datetime.utcnow().timestamp()}",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "integration_test",
            "payload": {}
        }
        
        response = await client.post(
            f"{BASE_URL}/publish",
            json=event,
            timeout=10.0
        )
        assert response.status_code == 200
        assert response.json()["status"] == "accepted"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
