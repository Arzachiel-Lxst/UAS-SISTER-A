import asyncpg
import asyncio
import json
from datetime import datetime
from typing import Optional, List, Dict, Any
import logging
from dateutil import parser as date_parser

logger = logging.getLogger(__name__)


class Database:
    def __init__(self, url: str):
        self.url = url
        self.pool: Optional[asyncpg.Pool] = None

    async def connect(self, max_retries=10, retry_delay=2):
        """Create connection pool to PostgreSQL with retry logic"""
        for attempt in range(max_retries):
            try:
                self.pool = await asyncpg.create_pool(
                    self.url,
                    min_size=5,
                    max_size=20,
                    command_timeout=60
                )
                logger.info("Database connection pool created")
                await self.init_schema()
                return
            except Exception as e:
                logger.warning(f"Database connection attempt {attempt + 1}/{max_retries} failed: {e}")
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    await asyncio.sleep(retry_delay)
                else:
                    logger.error("Max retries reached. Could not connect to database.")
                    raise

    async def init_schema(self):
        """Initialize database schema with unique constraints for deduplication"""
        async with self.pool.acquire() as conn:
            # Create events table with unique constraint on (topic, event_id)
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    id SERIAL PRIMARY KEY,
                    topic VARCHAR(255) NOT NULL,
                    event_id VARCHAR(255) NOT NULL,
                    timestamp TIMESTAMP NOT NULL,
                    source VARCHAR(255) NOT NULL,
                    payload JSONB NOT NULL,
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    CONSTRAINT unique_event UNIQUE (topic, event_id)
                );
            """)
            
            # Create stats table for tracking metrics
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS stats (
                    id SERIAL PRIMARY KEY,
                    metric_name VARCHAR(255) UNIQUE NOT NULL,
                    value BIGINT NOT NULL DEFAULT 0
                );
            """)
            
            # Create outbox table for reliable event publishing (outbox pattern)
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS outbox (
                    id SERIAL PRIMARY KEY,
                    topic VARCHAR(255) NOT NULL,
                    event_id VARCHAR(255) NOT NULL,
                    payload JSONB NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    processed BOOLEAN DEFAULT FALSE,
                    CONSTRAINT unique_outbox_event UNIQUE (topic, event_id)
                );
            """)
            
            # Initialize stats if not exists
            await conn.execute("""
                INSERT INTO stats (metric_name, value) 
                VALUES ('received', 0), ('unique_processed', 0), ('duplicate_dropped', 0)
                ON CONFLICT (metric_name) DO NOTHING;
            """)
            
            # Create indexes for query performance
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_topic ON events(topic);
                CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp);
                CREATE INDEX IF NOT EXISTS idx_outbox_processed ON outbox(processed, created_at);
            """)
            
            logger.info("Database schema initialized")

    async def increment_stat(self, metric_name: str, increment: int = 1):
        """Atomically increment a statistic counter"""
        async with self.pool.acquire() as conn:
            await conn.execute("""
                UPDATE stats 
                SET value = value + $1 
                WHERE metric_name = $2;
            """, increment, metric_name)

    async def get_stat(self, metric_name: str) -> int:
        """Get current value of a statistic"""
        async with self.pool.acquire() as conn:
            result = await conn.fetchval(
                "SELECT value FROM stats WHERE metric_name = $1",
                metric_name
            )
            return result or 0

    async def get_all_stats(self) -> Dict[str, int]:
        """Get all statistics"""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT metric_name, value FROM stats")
            return {row['metric_name']: row['value'] for row in rows}

    async def insert_event(
        self, 
        topic: str, 
        event_id: str, 
        timestamp: str, 
        source: str, 
        payload: Dict[str, Any]
    ) -> bool:
        """
        Insert event with idempotency using unique constraint.
        Returns True if inserted (new event), False if duplicate.
        This is transactional and atomic - prevents race conditions.
        Each event gets its own transaction to avoid aborting batch operations.
        """
        # Parse timestamp string to datetime object
        try:
            dt = date_parser.parse(timestamp)
        except Exception as e:
            logger.warning(f"Failed to parse timestamp '{timestamp}': {e}, using current time")
            dt = datetime.utcnow()
        
        # Convert payload dict to JSON string for PostgreSQL JSONB
        payload_json = json.dumps(payload) if isinstance(payload, dict) else payload
        
        # Each event gets its own connection and transaction
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                # Try to insert the event with ON CONFLICT DO NOTHING for idempotency
                result = await conn.execute("""
                    INSERT INTO events (topic, event_id, timestamp, source, payload)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (topic, event_id) DO NOTHING;
                """, topic, event_id, dt, source, payload_json)
                
                # Increment received counter
                await conn.execute("""
                    UPDATE stats 
                    SET value = value + 1 
                    WHERE metric_name = 'received';
                """)
                
                # Check if insert was successful (INSERT 0 0 means no insert occurred = duplicate)
                # INSERT 0 1 means 1 row was inserted (success)
                if "INSERT 0 0" in result:
                    # Duplicate event - no row inserted due to ON CONFLICT
                    await conn.execute("""
                        UPDATE stats 
                        SET value = value + 1 
                        WHERE metric_name = 'duplicate_dropped';
                    """)
                    logger.info(f"Duplicate event dropped: topic={topic}, event_id={event_id}")
                    return False
                else:
                    # New event inserted (INSERT 0 1 or similar)
                    await conn.execute("""
                        UPDATE stats 
                        SET value = value + 1 
                        WHERE metric_name = 'unique_processed';
                    """)
                    logger.info(f"New event processed: topic={topic}, event_id={event_id}")
                    return True

    async def get_events(self, topic: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        """Get events, optionally filtered by topic"""
        async with self.pool.acquire() as conn:
            if topic:
                rows = await conn.fetch("""
                    SELECT topic, event_id, timestamp, source, payload, processed_at
                    FROM events
                    WHERE topic = $1
                    ORDER BY processed_at DESC
                    LIMIT $2;
                """, topic, limit)
            else:
                rows = await conn.fetch("""
                    SELECT topic, event_id, timestamp, source, payload, processed_at
                    FROM events
                    ORDER BY processed_at DESC
                    LIMIT $1;
                """, limit)
            
            return [dict(row) for row in rows]

    async def get_topics(self) -> List[str]:
        """Get list of all unique topics"""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT DISTINCT topic FROM events ORDER BY topic;")
            return [row['topic'] for row in rows]

    async def close(self):
        """Close database connection pool"""
        if self.pool:
            await self.pool.close()
            logger.info("Database connection pool closed")

    async def insert_event_with_outbox(
        self,
        topic: str,
        event_id: str,
        timestamp: str,
        source: str,
        payload: Dict[str, Any]
    ) -> bool:
        """
        Insert event with outbox pattern for reliable publishing.
        This writes to both events table and outbox table in a single transaction.
        Returns True if inserted (new event), False if duplicate.
        """
        try:
            dt = date_parser.parse(timestamp)
        except Exception as e:
            logger.warning(f"Failed to parse timestamp '{timestamp}': {e}, using current time")
            dt = datetime.utcnow()
        
        payload_json = json.dumps(payload) if isinstance(payload, dict) else payload
        
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                # Insert to events table with dedup
                result = await conn.execute("""
                    INSERT INTO events (topic, event_id, timestamp, source, payload)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (topic, event_id) DO NOTHING;
                """, topic, event_id, dt, source, payload_json)
                
                # Insert to outbox table (only if event was new)
                if "INSERT 0 0" not in result:
                    await conn.execute("""
                        INSERT INTO outbox (topic, event_id, payload)
                        VALUES ($1, $2, $3)
                        ON CONFLICT (topic, event_id) DO NOTHING;
                    """, topic, event_id, payload_json)
                
                # Update stats
                await conn.execute("""
                    UPDATE stats 
                    SET value = value + 1 
                    WHERE metric_name = 'received';
                """)
                
                if "INSERT 0 0" in result:
                    await conn.execute("""
                        UPDATE stats 
                        SET value = value + 1 
                        WHERE metric_name = 'duplicate_dropped';
                    """)
                    logger.info(f"Duplicate event dropped (outbox): topic={topic}, event_id={event_id}")
                    return False
                else:
                    await conn.execute("""
                        UPDATE stats 
                        SET value = value + 1 
                        WHERE metric_name = 'unique_processed';
                    """)
                    logger.info(f"New event processed (outbox): topic={topic}, event_id={event_id}")
                    return True

    async def get_pending_outbox_events(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Get pending events from outbox for processing"""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, topic, event_id, payload, created_at
                FROM outbox
                WHERE processed = FALSE
                ORDER BY created_at ASC
                LIMIT $1;
            """, limit)
            return [dict(row) for row in rows]

    async def mark_outbox_processed(self, outbox_id: int) -> bool:
        """Mark an outbox event as processed"""
        async with self.pool.acquire() as conn:
            result = await conn.execute("""
                UPDATE outbox
                SET processed = TRUE
                WHERE id = $1;
            """, outbox_id)
            return "UPDATE 1" in result
