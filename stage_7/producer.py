"""
Kafka Producer for Stage-7 Audit Verdicts

Produces final audit verdict records to audit_verdict_topic with immutable storage.
"""

import json
import time
import logging
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

# Kafka imports
try:
    from kafka import KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("Warning: kafka-python not installed. Using mock Kafka for testing.")

from .verdict_processor import AuditVerdict

logger = logging.getLogger(__name__)

@dataclass
class ProducerConfig:
    """Configuration for Stage-7 producer."""
    bootstrap_servers: str = "127.0.0.1:9092"
    output_topic: str = "audit_verdict_topic"
    client_id: str = "stage-7-verdict-producer"
    acks: str = "all"  # Wait for all replicas (immutable records)
    retries: int = 5  # Higher retries for audit records
    batch_size: int = 16384
    linger_ms: int = 10
    compression_type: str = "gzip"

class MockProducer:
    """Mock producer for testing without Kafka."""
    
    def __init__(self, config: ProducerConfig):
        self.config = config
        self.messages_sent = 0
        self.verdicts = []  # Store sent verdicts for testing
        
    def send(self, topic: str, key: str, value: Dict[str, Any]):
        """Mock send - store verdict locally."""
        self.verdicts.append({
            "topic": topic,
            "key": key,
            "value": value,
            "timestamp": time.time()
        })
        self.messages_sent += 1
        logger.debug(f"Mock sent verdict {value.get('audit_id')} to {topic}")
        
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

class Stage7Producer:
    """
    Kafka producer for audit verdict records.
    
    Produces immutable audit verdict records to audit_verdict_topic
    with reliable delivery and proper ordering.
    """
    
    def __init__(self, config: ProducerConfig):
        """Initialize producer with configuration."""
        self.config = config
        self.producer = None
        
        # Statistics
        self.verdicts_sent = 0
        self.errors = 0
        self.start_time = time.time()
        
        logger.info(f"Initialized Stage-7 audit verdict producer")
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
                max_in_flight_requests_per_connection=1,
                request_timeout_ms=30000,
                retry_backoff_ms=100,
                metadata_max_age_ms=300000,
                connections_max_idle_ms=540000,
                enable_idempotence=True  # Important for audit records
            )
            
            logger.info("Kafka producer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise
    
    def publish_verdict(self, verdict: AuditVerdict) -> bool:
        """
        Publish audit verdict to Kafka.
        
        Args:
            verdict: Audit verdict to publish
            
        Returns:
            True if published successfully, False otherwise
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return False
        
        try:
            # Convert verdict to dict
            verdict_data = {
                "audit_id": verdict.audit_id,
                "case_id": verdict.case_id,
                "user_id": verdict.user_id,
                "verdict": verdict.verdict.value,
                "classification": verdict.classification.value,
                "severity": verdict.severity.value,
                "confidence": verdict.confidence,
                "evidence_summary": verdict.evidence_summary,
                "decision_timestamp": verdict.decision_timestamp,
                "auditor_notes": verdict.auditor_notes,
                "metadata": verdict.metadata
            }
            
            # Send message with audit_id as key for ordering
            future = self.producer.send(
                topic=self.config.output_topic,
                key=verdict.audit_id,
                value=verdict_data
            )
            
            # Block for acknowledgment (reliable delivery)
            record_metadata = future.get(timeout=15)  # Longer timeout for audit records
            
            self.verdicts_sent += 1
            
            logger.info(f"Published audit verdict {verdict.audit_id} for case {verdict.case_id}: "
                       f"{verdict.verdict.value} ({verdict.classification.value}) -> "
                       f"partition {record_metadata.partition}, "
                       f"offset {record_metadata.offset}")
            
            return True
            
        except Exception as e:
            self.errors += 1
            logger.error(f"Failed to publish audit verdict {verdict.audit_id}: {e}")
            return False
    
    def publish_verdicts_batch(self, verdicts: List[AuditVerdict]) -> int:
        """
        Publish multiple verdicts in batch.
        
        Args:
            verdicts: List of audit verdicts
            
        Returns:
            Number of successfully published verdicts
        """
        if not self.producer:
            logger.error("Producer not initialized")
            return 0
        
        success_count = 0
        
        for verdict in verdicts:
            if self.publish_verdict(verdict):
                success_count += 1
        
        return success_count
    
    def flush(self, timeout: float = 15.0):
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
                logger.info(f"Producer closed. Sent {self.verdicts_sent} audit verdicts "
                           f"with {self.errors} errors in {runtime:.2f}s")
                
        except Exception as e:
            logger.error(f"Error closing producer: {e}")
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get producer statistics."""
        runtime = time.time() - self.start_time
        
        stats = {
            "verdicts_sent": self.verdicts_sent,
            "errors": self.errors,
            "runtime_seconds": runtime,
            "verdicts_per_second": self.verdicts_sent / runtime if runtime > 0 else 0,
            "error_rate": self.errors / max(1, self.verdicts_sent),
            "output_topic": self.config.output_topic
        }
        
        return stats
