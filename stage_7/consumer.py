"""
Kafka Consumer for Stage-7 Audit Processing

Consumes audit_case_topic messages and produces final audit verdicts.
"""

import time
import threading
import logging
import json
import sys
import os
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
from collections import defaultdict, deque

# Add parent directory to path for imports when run directly
if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stage_7.audit_engine import AuditEngine, AuditDecision, DecisionSource
from stage_7.verdict_processor import VerdictProcessor, AuditVerdict
from stage_7.feedback_learning import FeedbackLearner
from stage_7.producer import Stage7Producer, ProducerConfig

# Kafka imports
try:
    from kafka import KafkaConsumer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("Warning: kafka-python not installed. Using mock Kafka for testing.")

logger = logging.getLogger(__name__)

@dataclass
class ConsumerConfig:
    """Configuration for Stage-7 consumer."""
    bootstrap_servers: str = "127.0.0.1:9092"
    input_topic: str = "audit_case_topic"
    output_topic: str = "audit_verdict_topic"
    consumer_group: str = "stage-7-audit-processing-v1"
    decision_source: str = "hybrid"  # human, policy_based, hybrid
    poll_timeout_ms: int = 1000
    learning_config_path: str = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "feedback_learning.json")
    verdict_storage_path: str = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "audit_verdicts.json")
    learning_batch_size: int = 10
    cleanup_interval_hours: int = 24

class MockConsumer:
    """Mock consumer for testing without Kafka."""
    
    def __init__(self, config: ConsumerConfig):
        self.config = config
        self.messages = []
        
    def poll(self, timeout_ms=None):
        """Mock poll - return empty batch."""
        return {}
    
    def close(self):
        """Mock close - no-op."""
        pass

class Stage7Consumer:
    """
    Kafka consumer for audit case processing.
    
    Consumes suspicious cases from Stage-6, applies audit decisions,
    produces final verdicts, and implements feedback learning.
    """
    
    def __init__(self, config: ConsumerConfig):
        """Initialize consumer with configuration."""
        self.config = config
        
        # Core components
        self.audit_engine = AuditEngine(
            decision_source=DecisionSource(config.decision_source)
        )
        self.verdict_processor = VerdictProcessor(
            storage_path=config.verdict_storage_path
        )
        self.feedback_learner = FeedbackLearner(
            learning_config_path=config.learning_config_path
        )
        self.producer = Stage7Producer(ProducerConfig(
            bootstrap_servers=config.bootstrap_servers,
            output_topic=config.output_topic
        ))
        
        # Kafka component
        self.consumer = None
        
        # Thread management
        self.consumer_thread = None
        self.running = False
        
        # Processing state
        self.case_queue = deque(maxlen=1000)  # Queue of cases to process
        self.processed_cases = 0
        self.verdicts_created = 0
        
        # Statistics
        self.start_time = time.time()
        self.last_cleanup = time.time()
        self.last_learning_batch = time.time()
        
        logger.info("Initialized Stage-7 audit processing consumer")
        logger.info(f"Input topic: {config.input_topic}")
        logger.info(f"Output topic: {config.output_topic}")
        logger.info(f"Decision source: {config.decision_source}")
    
    def _check_kafka_availability(self, max_retries: int = 3, backoff_seconds: int = 5) -> bool:
        """Check if Kafka is available before starting consumer."""
        for attempt in range(max_retries):
            try:
                test_consumer = KafkaConsumer(
                    bootstrap_servers=self.config.bootstrap_servers,
                    request_timeout_ms=5000
                )
                topics = test_consumer.topics()
                test_consumer.close()
                logger.info(f"Kafka available, found topics: {len(topics)}")
                return True
            except Exception as e:
                logger.warning(f"Kafka not available (attempt {attempt + 1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(backoff_seconds)
        
        logger.error("Kafka not available after retries")
        return False
    
    def _initialize_components(self):
        """Initialize Kafka consumer and producer."""
        if not KAFKA_AVAILABLE:
            logger.warning("Kafka not available - using mock components")
            self.consumer = MockConsumer(self.config)
            self.producer.initialize()
            return
        
        try:
            # Initialize consumer
            self.consumer = KafkaConsumer(
                self.config.input_topic,
                bootstrap_servers=self.config.bootstrap_servers,
                group_id=self.config.consumer_group,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                value_deserializer=self._safe_json_deserializer,
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                request_timeout_ms=40000,
                session_timeout_ms=30000,
                heartbeat_interval_ms=3000,
                max_poll_records=100,
                connections_max_idle_ms=540000
            )
            
            # Initialize producer
            self.producer.initialize()
            
            logger.info("Kafka components initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka components: {e}")
            raise
    
    def _safe_json_deserializer(self, message_bytes):
        """Safe JSON deserializer that handles malformed data."""
        if not message_bytes:
            logger.warning("Skipping empty audit case message")
            return None
        
        try:
            return json.loads(message_bytes.decode('utf-8'))
        except Exception as e:
            logger.warning(f"Skipping invalid audit case message: {e}")
            return None
    
    def start_consuming(self):
        """Start consuming messages in a separate thread."""
        if not self._check_kafka_availability():
            return
        
        self._initialize_components()
        
        self.running = True
        self.consumer_thread = threading.Thread(target=self._consume_loop, daemon=True)
        self.consumer_thread.start()
        
        logger.info("Stage-7 consumer started")
        
        # Wait for thread to finish (on shutdown)
        try:
            self.consumer_thread.join()
        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
            self.stop()
    
    def _consume_loop(self):
        """Main consumption loop."""
        logger.info("Starting audit processing consumption loop")
        
        try:
            while self.running:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=self.config.poll_timeout_ms)
                
                if not message_batch:
                    continue
                
                # Process messages
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        self._process_message(message)
                
                # Process queued cases and apply learning
                self._process_case_queue()
                self._apply_learning_updates()
                
                # Periodic maintenance
                self._perform_maintenance()
                
        except Exception as e:
            logger.error(f"Error in consumption loop: {e}")
            raise
        
        finally:
            self._cleanup()
    
    def _process_message(self, message):
        """Process a single audit case message."""
        try:
            # Skip invalid messages
            if message.value is None:
                return
            
            # Extract case data
            case_data = message.value
            print("RECEIVED CASE:", case_data)
            case_id = case_data.get("case_id", "")
            user_id = case_data.get("user_id", "")
            
            if not case_id or not user_id:
                logger.warning("Invalid audit case format")
                return
            
            # Add to processing queue
            self.case_queue.append({
                "case_data": case_data,
                "received_timestamp": time.time(),
                "message_key": message.key
            })
            
            self.processed_cases += 1
            
        except Exception as e:
            logger.error(f"Error processing audit case message: {e}")
    
    def _process_case_queue(self):
        """Process queued audit cases."""
        if not self.case_queue:
            return
        
        # Process cases in batch
        processed_count = 0
        max_batch_size = 50  # Process up to 50 cases per cycle
        
        while self.case_queue and processed_count < max_batch_size:
            case_item = self.case_queue.popleft()
            case_data = case_item["case_data"]
            
            try:
                # Create audit decision (in hybrid mode, no human input)
                audit_decision = self.audit_engine.evaluate_case(case_data)
                
                # Create final audit verdict
                audit_verdict = self.verdict_processor.create_verdict(
                    audit_decision, case_data
                )
                
                # Publish verdict
                published = self.producer.publish_verdict(audit_verdict)
                if published:
                    self.verdicts_created += 1
                    logger.info(f"Published audit verdict {audit_verdict.audit_id} "
                               f"for case {case_data['case_id']}: "
                               f"{audit_verdict.verdict.value}")
                
                # Process feedback for learning
                learning_update = self.feedback_learner.process_verdict_feedback(
                    audit_decision, case_data
                )
                
                # Add decision to engine history
                self.audit_engine.add_decision_to_history(audit_decision)
                
                processed_count += 1
                
            except Exception as e:
                logger.error(f"Error processing case {case_data.get('case_id', 'unknown')}: {e}")
        
        if processed_count > 0:
            logger.debug(f"Processed {processed_count} audit cases from queue")
    
    def _apply_learning_updates(self):
        """Apply pending learning updates in batches."""
        current_time = time.time()
        
        # Apply learning updates every 5 minutes
        if current_time - self.last_learning_batch >= 300:  # 5 minutes
            try:
                applied_count = self.feedback_learner.apply_pending_updates(
                    batch_size=self.config.learning_batch_size
                )
                
                if applied_count > 0:
                    logger.info(f"Applied {applied_count} learning updates")
                
                self.last_learning_batch = current_time
                
            except Exception as e:
                logger.error(f"Error applying learning updates: {e}")
    
    def _perform_maintenance(self):
        """Perform periodic maintenance tasks."""
        current_time = time.time()
        
        # Cleanup every configured interval
        if current_time - self.last_cleanup >= (self.config.cleanup_interval_hours * 3600):
            try:
                # Clean old verdicts
                self.verdict_processor.cleanup_old_verdicts()
                
                # Clean old learning updates
                # (This is handled by feedback learner internally)
                
                self.last_cleanup = current_time
                logger.info("Completed periodic maintenance cleanup")
                
            except Exception as e:
                logger.error(f"Error during maintenance: {e}")
    
    def _log_statistics(self):
        """Log processing statistics."""
        runtime = time.time() - self.start_time if hasattr(self, 'start_time') else 0
        
        stats = {
            "processed_cases": self.processed_cases,
            "verdicts_created": self.verdicts_created,
            "runtime_seconds": runtime,
            "queue_size": len(self.case_queue),
            "decision_source": self.config.decision_source
        }
        
        if runtime > 0:
            stats["cases_per_second"] = self.processed_cases / runtime
            stats["verdicts_per_second"] = self.verdicts_created / runtime
        
        logger.info(f"Stats: {stats}")
    
    def stop(self):
        """Stop consumer gracefully."""
        logger.info("Stopping Stage-7 consumer...")
        self.running = False
        
        if self.consumer_thread and self.consumer_thread.is_alive():
            self.consumer_thread.join(timeout=5)
        
        self._cleanup()
    
    def _cleanup(self):
        """Clean up resources."""
        try:
            if self.consumer:
                self.consumer.close()
                logger.info("Kafka consumer closed")
            
            if self.producer:
                self.producer.close()
                logger.info("Kafka producer closed")
            
            # Apply any remaining learning updates
            remaining_updates = len(self.feedback_learner.pending_updates)
            if remaining_updates > 0:
                applied = self.feedback_learner.apply_pending_updates(
                    batch_size=remaining_updates
                )
                logger.info(f"Applied {applied} remaining learning updates during shutdown")
            
            # Log final statistics
            self._log_statistics()
            
        except Exception as e:
            logger.error(f"Error during cleanup: {e}")
        
        logger.info("Stage-7 consumer stopped")
    
    def get_audit_statistics(self) -> Dict[str, Any]:
        """Get comprehensive audit statistics."""
        # Get statistics from all components
        engine_stats = self.audit_engine.get_decision_statistics()
        processor_stats = self.verdict_processor.get_verdict_statistics()
        learning_stats = self.feedback_learner.get_learning_statistics()
        
        # Combine with consumer stats
        runtime = time.time() - self.start_time
        
        combined_stats = {
            "consumer": {
                "processed_cases": self.processed_cases,
                "verdicts_created": self.verdicts_created,
                "runtime_seconds": runtime,
                "queue_size": len(self.case_queue),
                "decision_source": self.config.decision_source
            },
            "audit_engine": engine_stats,
            "verdict_processor": processor_stats,
            "feedback_learner": learning_stats
        }
        
        return combined_stats
    
    def get_case_details(self, case_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed information about a specific case."""
        # Look for case in recent processing
        for case_item in self.case_queue:
            case_data = case_item["case_data"]
            if case_data.get("case_id") == case_id:
                return {
                    "case_data": case_data,
                    "received_timestamp": case_item["received_timestamp"],
                    "status": "queued"
                }
        
        # Look for verdict
        verdict = self.verdict_processor.get_verdict_by_case_id(case_id)
        if verdict:
            return {
                "verdict": verdict,
                "status": "completed"
            }
        
        return None
    
    def export_audit_data(self, output_path: str, format_type: str = "json") -> bool:
        """Export audit data for external analysis."""
        try:
            # Export verdicts
            verdicts_path = output_path.replace(".json", "_verdicts.json")
            verdicts_success = self.verdict_processor.export_verdicts(
                verdicts_path, format_type
            )
            
            # Export learning model
            learning_path = output_path.replace(".json", "_learning_model.json")
            learning_success = self.feedback_learner.export_learning_model(learning_path)
            
            # Export statistics
            stats_path = output_path.replace(".json", "_statistics.json")
            stats = self.get_audit_statistics()
            with open(stats_path, 'w') as f:
                import json
                json.dump(stats, f, indent=2, default=str)
            
            success = verdicts_success and learning_success
            logger.info(f"Exported audit data to {output_path} (success: {success})")
            return success
            
        except Exception as e:
            logger.error(f"Failed to export audit data: {e}")
            return False
