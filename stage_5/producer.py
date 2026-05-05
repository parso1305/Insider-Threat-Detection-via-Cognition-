"""
Kafka producer for Stage-5 trajectory signals.

This module publishes trajectory analysis results to the trajectory_signal topic.

OUTPUT TOPIC: trajectory_signal
OUTPUT SCHEMA:
{
  "user": <user_id>,
  "current_phase": <phase>,
  "trajectory": "ESCALATING | STABLE | FLUCTUATING",
  "persistence_minutes": <int>,
  "progression_speed": "FAST | NORMAL | SLOW",
  "volatility": "LOW | HIGH",
  "intent_score": <float>,
  "intent_confidence": <float>
}
"""

import time
import threading
import logging
import json
from typing import Dict, Any, Optional
from dataclasses import dataclass, asdict

from .trajectory import TrajectorySignal

# Kafka imports
try:
    from kafka import KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("Warning: kafka-python not installed. Using mock Kafka for testing.")

logger = logging.getLogger(__name__)

@dataclass
class ProducerConfig:
    """Configuration for Stage-5 producer."""
    bootstrap_servers: str = "127.0.0.1:9092"
    output_topic: str = "trajectory_signal"
    client_id: str = "stage-5-trajectory-producer"
    acks: str = "all"  # Wait for all replicas
    retries: int = 3
    batch_size: int = 16384
    linger_ms: int = 10
    compression_type: str = "gzip"

class Stage5Producer:
    """
    Kafka producer for trajectory signals.
    
    Publishes trajectory analysis results with reliable delivery
    and proper message keying for per-user ordering.
    """
    
    def __init__(self, config: ProducerConfig):
        """Initialize producer with configuration."""
        self.config = config
        self.producer = None
        self.running = False
        
        # Statistics
        self.messages_sent = 0
        self.errors = 0
        self.start_time = time.time()
        
        logger.info("Initialized Stage-5 trajectory producer")
        logger.info(f"Output topic: {config.output_topic}")
    
    def initialize(self):
        """Initialize Kafka producer."""
        if not KAFKA_AVAILABLE:
            logger.error("Kafka not available - cannot initialize producer")
            return
        
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.config.bootstrap_servers,
                client_id=self.config.client_id,
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks=self.config.acks,
                retries=self.config.retries,
                batch_size=self.config.batch_size,
                linger_ms=self.config.linger_ms,
                compression_type=self.config.compression_type,
                max_in_flight_requests_per_connection=5,
                request_timeout_ms=30000,
                retry_backoff_ms=100,
                metadata_max_age_ms=300000,
                connections_max_idle_ms=540000
            )
            
            logger.info("Kafka producer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise
    
    def publish_trajectory(self, trajectory_signal: TrajectorySignal) -> bool:
        """
        Publish trajectory signal to Kafka.
        
        Args:
            trajectory_signal: Trajectory signal to publish
            
        Returns:
            True if published successfully, False otherwise
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return False
        
        try:
            # Convert trajectory signal to dict
            message_data = {
                "user": trajectory_signal.user,
                "current_phase": trajectory_signal.current_phase,
                "trajectory": trajectory_signal.trajectory,
                "persistence_minutes": int(trajectory_signal.persistence_minutes),
                "progression_speed": trajectory_signal.progression_speed,
                "volatility": trajectory_signal.volatility,
                "intent_score": round(trajectory_signal.intent_score, 3),
                "intent_confidence": round(trajectory_signal.intent_confidence, 3),
                "timestamp": trajectory_signal.timestamp
            }
            
            # Add debug flag if present
            if hasattr(trajectory_signal, 'debug') and trajectory_signal.debug:
                message_data["debug"] = True
            
            # Send message with user_id as key for ordering
            future = self.producer.send(
                topic=self.config.output_topic,
                key=trajectory_signal.user,
                value=message_data
            )
            
            # Block for acknowledgment (reliable delivery)
            record_metadata = future.get(timeout=10)
            
            self.messages_sent += 1
            
            logger.debug(f"Published trajectory for {trajectory_signal.user}: "
                        f"{trajectory_signal.trajectory} -> "
                        f"partition {record_metadata.partition}, "
                        f"offset {record_metadata.offset}")
            
            return True
            
        except Exception as e:
            self.errors += 1
            logger.error(f"Failed to publish trajectory for {trajectory_signal.user}: {e}")
            return False
    
    def publish_batch(self, trajectory_signals: list) -> int:
        """
        Publish multiple trajectory signals in batch.
        
        Args:
            trajectory_signals: List of trajectory signals
            
        Returns:
            Number of successfully published signals
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return 0
        
        success_count = 0
        
        for signal in trajectory_signals:
            if self.publish_trajectory(signal):
                success_count += 1
        
        return success_count
    
    def publish_trajectory_direct(self, trajectory_data: dict) -> bool:
        """
        Publish trajectory data directly to Kafka.
        
        Args:
            trajectory_data: Trajectory data dictionary
            
        Returns:
            True if published successfully, False otherwise
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return False
        
        try:
            # Send message with user_id as key for ordering
            future = self.producer.send(
                topic=self.config.output_topic,
                key=trajectory_data.get("user"),
                value=trajectory_data
            )
            
            # Block for acknowledgment (reliable delivery)
            record_metadata = future.get(timeout=10)
            
            self.messages_sent += 1
            
            logger.debug(f"Published trajectory for {trajectory_data.get('user')}: "
                        f"{trajectory_data.get('trajectory')} -> "
                        f"partition {record_metadata.partition}, "
                        f"offset {record_metadata.offset}")
            
            return True
            
        except Exception as e:
            self.errors += 1
            logger.error(f"Failed to publish trajectory: {e}")
            return False
    
    def flush(self, timeout: float = 10.0):
        """Flush any pending messages."""
        if self.producer:
            try:
                self.producer.flush(timeout=timeout)
                logger.debug("Producer flushed successfully")
            except Exception as e:
                logger.error(f"Error flushing producer: {e}")
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get producer statistics."""
        runtime = time.time() - self.start_time
        
        return {
            "messages_sent": self.messages_sent,
            "errors": self.errors,
            "success_rate": (self.messages_sent / max(1, self.messages_sent + self.errors)) * 100,
            "messages_per_second": self.messages_sent / max(1, runtime),
            "runtime_seconds": runtime,
            "output_topic": self.config.output_topic
        }
    
    def close(self):
        """Close the producer gracefully."""
        logger.info("Closing Stage-5 producer...")
        
        if self.producer:
            try:
                # Flush any remaining messages
                self.flush(timeout=10)
                
                # Close producer
                self.producer.close()
                
                logger.info(f"Producer closed. Sent {self.messages_sent} messages "
                           f"with {self.errors} errors")
                
            except Exception as e:
                logger.error(f"Error closing producer: {e}")
        
        self.running = False

class MockProducer(Stage5Producer):
    """
    Mock producer for testing without Kafka.
    
    Stores published messages in memory for inspection.
    """
    
    def __init__(self, config: ProducerConfig):
        """Initialize mock producer."""
        super().__init__(config)
        self.published_messages = []
        logger.info("Using mock producer (Kafka not available)")
    
    def initialize(self):
        """Mock initialization - no actual Kafka producer."""
        logger.info("Mock producer initialized")
    
    def publish_trajectory(self, trajectory_signal: TrajectorySignal) -> bool:
        """Mock publish - store in memory."""
        try:
            message_data = {
                "user": trajectory_signal.user,
                "current_phase": trajectory_signal.current_phase,
                "trajectory": trajectory_signal.trajectory,
                "persistence_minutes": int(trajectory_signal.persistence_minutes),
                "progression_speed": trajectory_signal.progression_speed,
                "volatility": trajectory_signal.volatility,
                "intent_score": round(trajectory_signal.intent_score, 3),
                "intent_confidence": round(trajectory_signal.intent_confidence, 3),
                "timestamp": trajectory_signal.timestamp
            }
            
            self.published_messages.append({
                "topic": self.config.output_topic,
                "key": trajectory_signal.user,
                "value": message_data,
                "timestamp": time.time()
            })
            
            self.messages_sent += 1
            
            logger.debug(f"Mock published trajectory for {trajectory_signal.user}: "
                        f"{trajectory_signal.trajectory}")
            
            return True
            
        except Exception as e:
            self.errors += 1
            logger.error(f"Failed to mock publish trajectory: {e}")
            return False
    
    def flush(self, timeout: float = 10.0):
        """Mock flush - no action needed."""
        logger.debug("Mock producer flushed")
    
    def close(self):
        """Mock close - no action needed."""
        logger.info(f"Mock producer closed. Sent {self.messages_sent} messages")
        self.running = False
    
    def get_published_messages(self) -> list:
        """Get all published messages for testing."""
        return self.published_messages.copy()
    
    def clear_messages(self):
        """Clear published messages for testing."""
        self.published_messages.clear()

# Factory function to create appropriate producer
def create_producer(config: ProducerConfig) -> Stage5Producer:
    """
    Create producer based on Kafka availability.
    
    Args:
        config: Producer configuration
        
    Returns:
        Stage5Producer instance (real or mock)
    """
    if KAFKA_AVAILABLE:
        return Stage5Producer(config)
    else:
        return MockProducer(config)
