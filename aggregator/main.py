from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
from contextlib import asynccontextmanager
import logging
import time
import asyncio
from typing import Optional
import redis.asyncio as redis

from config import get_settings
from database import Database
from models import Event, BatchEvents, StatsResponse, EventResponse

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Global state
db: Optional[Database] = None
redis_client: Optional[redis.Redis] = None
start_time = time.time()
settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup and shutdown"""
    global db, redis_client
    
    # Startup
    logger.info("Starting aggregator service...")
    
    # Connect to database
    db = Database(settings.database_url)
    await db.connect()
    
    # Connect to Redis (for pub/sub broker) with retry
    try:
        redis_client = redis.from_url(settings.redis_url)
        for attempt in range(10):
            try:
                await redis_client.ping()
                logger.info("Connected to Redis broker")
                break
            except Exception as e:
                logger.warning(f"Redis connection attempt {attempt + 1}/10 failed: {e}")
                if attempt < 9:
                    await asyncio.sleep(2)
                else:
                    logger.warning("Could not connect to Redis after 10 attempts. Continuing without broker.")
    except Exception as e:
        logger.warning(f"Could not connect to Redis: {e}. Continuing without broker.")
    
    logger.info("Aggregator service started successfully")
    
    yield
    
    # Shutdown
    logger.info("Shutting down aggregator service...")
    if db:
        await db.close()
    if redis_client:
        await redis_client.close()
    logger.info("Aggregator service shutdown complete")


app = FastAPI(
    title=settings.app_name,
    description="Distributed Pub-Sub Log Aggregator with Idempotent Consumer",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": settings.app_name}


@app.post("/publish")
async def publish_event(event: Event, background_tasks: BackgroundTasks):
    """
    Publish a single event to the aggregator.
    Implements idempotency via unique constraint on (topic, event_id).
    """
    try:
        # Insert event with deduplication (transactional)
        is_new = await db.insert_event(
            topic=event.topic,
            event_id=event.event_id,
            timestamp=event.timestamp,
            source=event.source,
            payload=event.payload
        )
        
        # Publish to Redis broker if available (for pub-sub pattern)
        if redis_client:
            try:
                await redis_client.publish(
                    f"topic:{event.topic}",
                    event.model_dump_json()
                )
            except Exception as e:
                logger.warning(f"Failed to publish to Redis: {e}")
        
        status = "accepted" if is_new else "duplicate"
        return {
            "status": status,
            "topic": event.topic,
            "event_id": event.event_id,
            "message": "Event processed successfully" if is_new else "Duplicate event ignored"
        }
        
    except Exception as e:
        logger.error(f"Error processing event: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/publish/batch")
async def publish_batch(batch: BatchEvents, background_tasks: BackgroundTasks):
    """
    Publish multiple events in a batch.
    Each event is processed individually with idempotency.
    Partial success is allowed - invalid events don't fail the entire batch.
    """
    results = []
    success_count = 0
    duplicate_count = 0
    error_count = 0
    
    for event in batch.events:
        try:
            is_new = await db.insert_event(
                topic=event.topic,
                event_id=event.event_id,
                timestamp=event.timestamp,
                source=event.source,
                payload=event.payload
            )
            
            # Publish to Redis broker if available
            if redis_client:
                try:
                    await redis_client.publish(
                        f"topic:{event.topic}",
                        event.model_dump_json()
                    )
                except Exception as e:
                    logger.warning(f"Failed to publish to Redis: {e}")
            
            if is_new:
                success_count += 1
                results.append({
                    "event_id": event.event_id,
                    "status": "accepted"
                })
            else:
                duplicate_count += 1
                results.append({
                    "event_id": event.event_id,
                    "status": "duplicate"
                })
                
        except Exception as e:
            error_count += 1
            results.append({
                "event_id": event.event_id,
                "status": "error",
                "error": str(e)
            })
    
    return {
        "total": len(batch.events),
        "accepted": success_count,
        "duplicate": duplicate_count,
        "error": error_count,
        "results": results
    }


@app.get("/events")
async def get_events(topic: Optional[str] = None, limit: int = 100):
    """
    Get processed events, optionally filtered by topic.
    """
    try:
        events = await db.get_events(topic=topic, limit=limit)
        return {
            "count": len(events),
            "events": events
        }
    except Exception as e:
        logger.error(f"Error fetching events: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/stats")
async def get_stats():
    """
    Get system statistics including received, unique_processed, duplicate_dropped,
    topics, and uptime.
    """
    try:
        stats = await db.get_all_stats()
        topics = await db.get_topics()
        uptime = time.time() - start_time
        
        return StatsResponse(
            received=stats.get('received', 0),
            unique_processed=stats.get('unique_processed', 0),
            duplicate_dropped=stats.get('duplicate_dropped', 0),
            topics=topics,
            uptime_seconds=uptime
        )
    except Exception as e:
        logger.error(f"Error fetching stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/")
async def root():
    """Root endpoint with service information"""
    return {
        "service": settings.app_name,
        "version": "1.0.0",
        "endpoints": {
            "health": "/health",
            "publish": "/publish",
            "publish_batch": "/publish/batch",
            "events": "/events",
            "stats": "/stats"
        }
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
