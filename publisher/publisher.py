import requests
import time
import random
import uuid
import os
from datetime import datetime
from typing import List, Dict, Any
import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EventPublisher:
    def __init__(self, target_url: str):
        self.target_url = target_url.rstrip('/')
        self.topics = ["user_activity", "system_logs", "api_calls", "errors", "metrics"]
        self.sources = ["service_a", "service_b", "service_c", "gateway"]
    
    def generate_event(self, duplicate_probability: float = 0.0) -> Dict[str, Any]:
        """Generate a random event with optional duplicate probability"""
        topic = random.choice(self.topics)
        source = random.choice(self.sources)
        
        # Decide if this should be a duplicate
        if random.random() < duplicate_probability:
            # Use a fixed event_id for duplicate
            event_id = "duplicate-event-123"
        else:
            event_id = str(uuid.uuid4())
        
        event = {
            "topic": topic,
            "event_id": event_id,
            "timestamp": datetime.utcnow().isoformat(),
            "source": source,
            "payload": {
                "message": f"Sample event from {source}",
                "value": random.randint(1, 100),
                "metadata": {
                    "region": random.choice(["us-east", "us-west", "eu-west"]),
                    "version": "1.0.0"
                }
            }
        }
        return event
    
    def publish_single(self, event: Dict[str, Any]) -> bool:
        """Publish a single event to the aggregator"""
        try:
            response = requests.post(
                f"{self.target_url}/publish",
                json=event,
                timeout=5
            )
            if response.status_code == 200:
                logger.info(f"Published event: {event['event_id']} - {response.json()['status']}")
                return True
            else:
                logger.error(f"Failed to publish event: {response.status_code} - {response.text}")
                return False
        except requests.exceptions.RequestException as e:
            logger.error(f"Request error: {e}")
            return False
    
    def publish_batch(self, events: List[Dict[str, Any]]) -> bool:
        """Publish a batch of events to the aggregator"""
        try:
            response = requests.post(
                f"{self.target_url}/publish/batch",
                json={"events": events},
                timeout=10
            )
            if response.status_code == 200:
                result = response.json()
                logger.info(f"Published batch: {result['total']} events, "
                          f"{result['accepted']} accepted, {result['duplicate']} duplicates, "
                          f"{result['error']} errors")
                if result['error'] > 0:
                    # Log first few errors for debugging
                    error_results = [r for r in result['results'] if r.get('status') == 'error']
                    for err in error_results[:3]:
                        logger.error(f"Event error: {err}")
                return True
            else:
                logger.error(f"Failed to publish batch: {response.status_code} - {response.text}")
                return False
        except requests.exceptions.RequestException as e:
            logger.error(f"Request error: {e}")
            return False
    
    def run_continuous(self, 
                      duration_seconds: int = 60, 
                      rate_per_second: int = 10,
                      duplicate_probability: float = 0.3):
        """Run continuous event generation for specified duration"""
        logger.info(f"Starting continuous publishing for {duration_seconds} seconds "
                   f"at {rate_per_second} events/sec with {duplicate_probability*100}% duplicates")
        
        start_time = time.time()
        event_count = 0
        success_count = 0
        
        while time.time() - start_time < duration_seconds:
            # Generate batch of events
            batch_size = rate_per_second
            events = [self.generate_event(duplicate_probability) for _ in range(batch_size)]
            
            # Publish batch
            if self.publish_batch(events):
                success_count += 1
            
            event_count += batch_size
            
            # Sleep to maintain rate
            time.sleep(1)
        
        elapsed = time.time() - start_time
        logger.info(f"Completed: {event_count} events sent in {elapsed:.2f} seconds "
                   f"({event_count/elapsed:.2f} events/sec)")
        
        # Get final stats
        try:
            stats_response = requests.get(f"{self.target_url}/stats", timeout=5)
            if stats_response.status_code == 200:
                stats = stats_response.json()
                logger.info(f"Final stats: {stats}")
        except Exception as e:
            logger.error(f"Failed to get stats: {e}")
    
    def run_stress_test(self, 
                       total_events: int = 20000,
                       batch_size: int = 100,
                       duplicate_probability: float = 0.3):
        """Run stress test with specified number of events"""
        logger.info(f"Starting stress test: {total_events} events, "
                   f"batch size {batch_size}, {duplicate_probability*100}% duplicates")
        
        start_time = time.time()
        event_count = 0
        success_count = 0
        
        while event_count < total_events:
            # Generate batch
            current_batch_size = min(batch_size, total_events - event_count)
            events = [self.generate_event(duplicate_probability) for _ in range(current_batch_size)]
            
            # Publish batch
            if self.publish_batch(events):
                success_count += 1
            
            event_count += current_batch_size
            
            # Small delay to avoid overwhelming
            time.sleep(0.01)
        
        elapsed = time.time() - start_time
        logger.info(f"Stress test completed: {event_count} events in {elapsed:.2f} seconds "
                   f"({event_count/elapsed:.2f} events/sec)")
        
        # Get final stats
        try:
            stats_response = requests.get(f"{self.target_url}/stats", timeout=5)
            if stats_response.status_code == 200:
                stats = stats_response.json()
                logger.info(f"Final stats: {stats}")
        except Exception as e:
            logger.error(f"Failed to get stats: {e}")


def main():
    import argparse
    
    # Get target URL from environment variable or use default
    default_target = os.getenv("TARGET_URL", "http://localhost:8080")
    
    parser = argparse.ArgumentParser(description="Event Publisher for Log Aggregator")
    parser.add_argument("--target", default=default_target, 
                       help="Target aggregator URL")
    parser.add_argument("--mode", choices=["continuous", "stress", "single"], 
                       default="continuous", help="Publishing mode")
    parser.add_argument("--duration", type=int, default=60,
                       help="Duration in seconds (for continuous mode)")
    parser.add_argument("--rate", type=int, default=10,
                       help="Events per second (for continuous mode)")
    parser.add_argument("--total", type=int, default=20000,
                       help="Total events (for stress mode)")
    parser.add_argument("--batch-size", type=int, default=100,
                       help="Batch size for publishing")
    parser.add_argument("--duplicate-prob", type=float, default=0.3,
                       help="Probability of duplicate events (0.0-1.0)")
    
    args = parser.parse_args()
    
    logger.info(f"Connecting to aggregator at: {args.target}")
    publisher = EventPublisher(args.target)
    
    if args.mode == "continuous":
        publisher.run_continuous(
            duration_seconds=args.duration,
            rate_per_second=args.rate,
            duplicate_probability=args.duplicate_prob
        )
    elif args.mode == "stress":
        publisher.run_stress_test(
            total_events=args.total,
            batch_size=args.batch_size,
            duplicate_probability=args.duplicate_prob
        )
    elif args.mode == "single":
        event = publisher.generate_event(args.duplicate_prob)
        publisher.publish_single(event)


if __name__ == "__main__":
    main()
