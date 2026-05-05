"""
Kafka Producer for Stage-6 Audit Cases

Produces suspicious case objects to audit_case_topic with reliable delivery.
"""

import json
import time
import logging
import os
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

# Kafka imports
try:
    from kafka import KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("Warning: kafka-python not installed. Using mock Kafka for testing.")

from .case_creation import CaseObject

logger = logging.getLogger(__name__)

@dataclass
class ProducerConfig:
    """Configuration for Stage-6 producer."""
    bootstrap_servers: str = "127.0.0.1:9092"
    output_topic: str = "audit_case_topic"
    client_id: str = "stage-6-case-producer"
    acks: str = "all"  # Wait for all replicas
    retries: int = 3
    batch_size: int = 16384
    linger_ms: int = 10
    compression_type: str = "gzip"

class MockProducer:
    """Mock producer for testing without Kafka."""
    
    def __init__(self, config: ProducerConfig):
        self.config = config
        self.messages_sent = 0
        self.messages = []  # Store sent messages for testing
        
    def send(self, topic: str, key: str, value: Dict[str, Any]):
        """Mock send - store message locally."""
        self.messages.append({
            "topic": topic,
            "key": key,
            "value": value,
            "timestamp": time.time()
        })
        self.messages_sent += 1
        logger.debug(f"Mock sent case {value.get('case_id')} to {topic}")
        
        # Return mock future
        class MockFuture:
            def get(self, timeout=None):
                class MockMetadata:
                    def __init__(self):
                        self.partition = 0
                        self.offset = self.messages_sent - 1
                return MockMetadata()
        
        return MockFuture()
    
    def flush(self, timeout=None):
        """Mock flush - no-op."""
        pass
    
    def close(self):
        """Mock close - no-op."""
        pass

class Stage6Producer:
    """
    Kafka producer for audit case objects.
    
    Produces suspicious cases to audit_case_topic with reliable delivery
    and proper message ordering per user.
    """
    
    def __init__(self, config: ProducerConfig):
        """Initialize producer with configuration."""
        self.config = config
        self.producer = None
        
        # Statistics
        self.messages_sent = 0
        self.errors = 0
        self.start_time = time.time()
        
        self.dlq_path = os.getenv("STAGE_6_DLQ_PATH", "data/producer_dlq.json")
        
        logger.info(f"Initialized Stage-6 case producer")
        logger.info(f"Output topic: {config.output_topic}")
    
    def initialize(self):
        """Initialize Kafka producer."""
        if not KAFKA_AVAILABLE:
            logger.warning("Kafka not available - using mock producer")
            self.producer = MockProducer(self.config)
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
    
    def publish_case(self, case: CaseObject) -> bool:
        """
        Publish suspicious case to Kafka.
        
        Args:
            case: Case object to publish
            
        Returns:
            True if published successfully, False otherwise
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return False
        
        try:
            # Convert case to dict
            case_data = {
                "case_id": case.case_id,
                "user_id": case.user_id,
                "risk_score": case.risk_score,
                "risk_band": case.risk_band.value,
                "top_contributing_factors": case.top_contributing_factors,
                "summarized_timeline": [
                    {
                        "timestamp": event.timestamp,
                        "event_type": event.event_type,
                        "severity": event.severity,
                        "description": event.description,
                        "factors": event.factors
                    }
                    for event in case.summarized_timeline
                ],
                "confidence_score": case.confidence_score,
                "created_timestamp": case.created_timestamp,
                "metadata": case.metadata
            }
            
            # Send message with user_id as key for ordering
            future = self.producer.send(
                topic=self.config.output_topic,
                key=case.user_id,
                value=case_data
            )
            
            # Async callbacks for reliable delivery
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error, case_data)
            
            return True
            
        except Exception as e:
            self.errors += 1
            logger.error(f"Failed to publish case {case.case_id}: {e}")
            return False
            
    def publish_baseline(self, data: dict) -> bool:
        """
        Publish baseline/deviation output for every user (debug + analytics).
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return False

        try:
            future = self.producer.send(
                topic="baseline_output",          # NEW topic for baseline stream
                key=data.get("user"),
                value=data
            )
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error, data)
            return True

        except Exception as e:
            self.errors += 1
            logger.error(f"Failed to publish baseline: {e}")
            self._write_to_dlq({"error": str(e), "data": data})
            return False
            
    def _on_send_success(self, record_metadata):
        self.messages_sent += 1
        logger.debug(f"Message published -> partition {record_metadata.partition}, offset {record_metadata.offset}")
        
    def _on_send_error(self, exc, message_data):
        self.errors += 1
        logger.error(f"Failed to publish message: {exc}")
        self._write_to_dlq({"error": str(exc), "data": message_data})
        
    def _write_to_dlq(self, payload: dict):
        try:
            os.makedirs(os.path.dirname(self.dlq_path), exist_ok=True)
            with open(self.dlq_path, 'a') as f:
                f.write(json.dumps(payload) + '\\n')
        except Exception as e:
            logger.error(f"Failed to write to DLQ: {e}")
    
    def publish_cases_batch(self, cases: List[CaseObject]) -> int:
        """
        Publish multiple cases in batch.
        
        Args:
            cases: List of case objects
            
        Returns:
            Number of successfully published cases
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return 0
        
        success_count = 0
        
        for case in cases:
            if self.publish_case(case):
                success_count += 1
        
        return success_count
    
    def flush(self, timeout: float = 10.0):
        """Flush any pending messages."""
        if self.producer:
            try:
                self.producer.flush(timeout=timeout)
                logger.debug("Producer flushed successfully")
            except Exception as e:
                logger.error(f"Error flushing producer: {e}")
    
    def close(self):
        """Close producer and log statistics."""
        try:
            if self.producer:
                self.flush()
                self.producer.close()
                
                runtime = time.time() - self.start_time
                logger.info(f"Producer closed. Sent {self.messages_sent} messages "
                           f"with {self.errors} errors in {runtime:.2f}s")
                
        except Exception as e:
            logger.error(f"Error closing producer: {e}")
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get producer statistics."""
        runtime = time.time() - self.start_time
        
        stats = {
            "messages_sent": self.messages_sent,
            "errors": self.errors,
            "runtime_seconds": runtime,
            "messages_per_second": self.messages_sent / runtime if runtime > 0 else 0,
            "error_rate": self.errors / max(1, self.messages_sent)
        }
        
        return stats
