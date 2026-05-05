"""
Kafka Consumer for Stage-6 Risk Consolidation

Consumes trajectory_signal messages and produces audit cases.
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

from stage_6.risk_consolidation import RiskConsolidator, RiskFactors, UnifiedRiskScore
from stage_6.case_creation import CaseCreator, CaseObject
from stage_6.producer import Stage6Producer, ProducerConfig
from stage_6.baseline_model import BaselineModel
from stage_6.visualization import VisualizationEngine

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
    """Configuration for Stage-6 consumer."""
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    input_topic: str = os.getenv("STAGE_6_INPUT_TOPIC", "trajectory_signal")
    output_topic: str = os.getenv("STAGE_6_OUTPUT_TOPIC", "audit_case_topic")
    consumer_group: str = os.getenv("STAGE_6_CONSUMER_GROUP", "stage-6-baseline-deviation-v3")
    poll_timeout_ms: int = int(os.getenv("POLL_TIMEOUT_MS", "1000"))
    case_persistence_path: str = os.getenv("CASE_PERSISTENCE_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "audit_cases.json"))
    baseline_persistence_path: str = os.getenv("BASELINE_PERSISTENCE_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "user_behavior_baseline.json"))
    cleanup_interval_hours: int = int(os.getenv("CLEANUP_INTERVAL_HOURS", "24"))
    max_cases_per_user: int = int(os.getenv("MAX_CASES_PER_USER", "100"))
    enable_visualization: bool = os.getenv("ENABLE_VISUALIZATION", "False").lower() in ("true", "1", "yes")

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

class Stage6Consumer:
    """
    Kafka consumer for trajectory_signal messages from Stage-5.
    
    Consumes risk factors and consolidates them into unified risk scores,
    creating suspicious cases for elevated risk users.
    """
    
    def __init__(self, config: ConsumerConfig):
        """Initialize consumer with configuration."""
        self.config = config

        print("DEBUG TOPIC:", self.config.input_topic)   # ← ADD THIS LINE
        
        # Core components
        self.risk_consolidator = RiskConsolidator()
        self.case_creator = CaseCreator()
        self.producer = Stage6Producer(ProducerConfig(
            bootstrap_servers=config.bootstrap_servers,
            output_topic=config.output_topic
        ))
        
        self.baseline_model = BaselineModel()
        self.viz_engine = VisualizationEngine()
        
        # Kafka component
        self.consumer = None
        
        # Thread management
        self.consumer_thread = None
        self.running = False
        
        # User state tracking
        self.user_events = defaultdict(lambda: deque(maxlen=50))  # Recent events per user
        self.user_risk_history = defaultdict(list)  # Risk score history per user
        self.state_lock = threading.Lock()
        
        # Statistics
        self.processed_count = 0
        self.cases_created = 0
        self.start_time = time.time()
        self.last_cleanup = time.time()
        
        logger.info("Initialized Stage-6 risk consolidation consumer")
        logger.info(f"Input topic: {config.input_topic}")
        logger.info(f"Output topic: {config.output_topic}")
    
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

            logger.info(f"FINAL INPUT TOPIC USED: {self.config.input_topic}")
            
            logger.info("Stage-6 producer initialized")
            logger.info(f"Consuming from topic: {self.config.input_topic}")
            
        except Exception as e:
            logger.error(f"Failed to initialize Kafka components: {e}")
            raise
    
    def _safe_json_deserializer(self, message_bytes):
        """Safe JSON deserializer that handles malformed data."""
        if not message_bytes:
            return None
        
        try:
            return json.loads(message_bytes.decode('utf-8'))
        except Exception as e:
            logger.warning(f"Skipping invalid Kafka message: {e}")
            return None
    
    def start_consuming(self):
        """Start consuming messages in a separate thread."""
        if not self._check_kafka_availability():
            return
        
        self._initialize_components()
        
        self.running = True
        self.consumer_thread = threading.Thread(target=self._consume_loop, daemon=True)
        self.consumer_thread.start()
        
        logger.info("Stage-6 consumer started")
        
        # Wait for thread to finish (on shutdown)
        try:
            self.consumer_thread.join()
        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
            self.stop()
    
    def _consume_loop(self):
        """Main consumption loop."""
        logger.info("Starting risk consolidation consumption loop")
        
        try:
            while self.running:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=self.config.poll_timeout_ms)
                
                if not message_batch:
                    continue
                
                print("POLLING...")
                print("BATCH SIZE:", sum(len(messages) for messages in message_batch.values()))
                
                # Process messages
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        self._process_message(message)
                
                # Periodic cleanup
                self._perform_maintenance()
                
        except Exception as e:
            logger.error(f"Error in consumption loop: {e}")
            raise
        
        finally:
            self._cleanup()
    
    def _process_message(self, message):
        """Process a single suspicious memory message."""
        try:
            # Skip invalid messages
            if message.value is None:
                return
            
            # Extract message data
            suspicious_data = message.value
            logger.debug(f"[S6 RECEIVED RAW] {message.value}")
            
            if not suspicious_data:
                return
            
            # Extract user_id from Kafka key OR fallback to payload
            user_id = message.key or suspicious_data.get("user")
            
            if not user_id and not suspicious_data:
                logger.warning("Missing user_id in message")
                return
                
            logger.debug(f"[S6 RECEIVED] user={user_id} raw={suspicious_data}")
            
            logger.info(f"[S6] Consumed message for user={user_id}")
            
            # Convert to risk factors
            risk_factors = RiskFactors.from_stage5_output(suspicious_data)
            
            with self.state_lock:
                # Store recent event for timeline
                self.user_events[user_id].append({
                    "timestamp": risk_factors.timestamp,
                    "type": suspicious_data.get("event_type", "behavioral_anomaly"),
                    "phase": suspicious_data.get("current_phase", "unknown"),
                    "trajectory": suspicious_data.get("trajectory", "unknown"),
                    "knowledge_factor": risk_factors.K,
                    "urgency_factor": risk_factors.U,
                    "intent_factor": risk_factors.I,
                    "risk_factor": risk_factors.R,
                    "persistence_factor": risk_factors.P,
                    "temporal_factor": risk_factors.T
                })
            
            # --- BASELINE DEVIATION LOGIC ---
            # Extract fields from Stage-5 output
            current_intent = (
                suspicious_data.get("intent_score") or
                suspicious_data.get("intent") or
                suspicious_data.get("I") or
                0.0
            )
            logger.debug(f"[S6 PARSED] user={user_id}, intent={current_intent}")
            phase = suspicious_data.get("phase", suspicious_data.get("current_phase", "BENIGN_BASELINE"))
            trajectory = suspicious_data.get("trajectory", "STABLE")
            timestamp = suspicious_data.get("timestamp", time.time())
            
            # Update baseline
            baseline_eval = self.baseline_model.update_and_evaluate(user_id, current_intent, phase)
            mean_intent = baseline_eval["mean_intent"]
            std_intent = baseline_eval["std_intent"]
            deviation = baseline_eval["deviation"]
            deviation_risk = baseline_eval["risk"]
            
            # Log S6 evaluation
            logger.info(f"[S6] user={user_id} deviation={deviation:.2f} risk={deviation_risk}")
            logger.debug(f"[S6 DEBUG] user={user_id}, intent={current_intent:.3f}, deviation={deviation:.3f}, risk={deviation_risk}, phase={phase}, trajectory={trajectory}")
            
            # Always emit the baseline output
            baseline_output = {
                "user": user_id,
                "timestamp": timestamp,
                "intent": current_intent,
                "baseline_mean": mean_intent,
                "baseline_std": std_intent,
                "deviation": deviation,
                "risk": deviation_risk,
                "phase": phase,
                "trajectory": trajectory
            }
            logger.debug(f"[S6 OUTPUT] user={user_id}, deviation={deviation}, risk={deviation_risk}")
            self.producer.publish_baseline(baseline_output)
            
            # Calculate unified risk score
            unified_risk = self.risk_consolidator.calculate_unified_risk(risk_factors)
            
            # Integrate baseline deviation into risk score
            if deviation_risk == "HIGH":
                unified_risk.score += 10.0
            elif deviation_risk == "MEDIUM":
                unified_risk.score += 5.0
                
            # Reclassify band after baseline boosting
            unified_risk.score = min(100.0, max(0.0, unified_risk.score))
            unified_risk.band = self.risk_consolidator.thresholds.classify(unified_risk.score)
            
            with self.state_lock:
                # Store risk history
                self.user_risk_history[user_id].append(unified_risk)
                
                # Keep only recent history
                if len(self.user_risk_history[user_id]) > 100:
                    self.user_risk_history[user_id] = self.user_risk_history[user_id][-100:]
                
                events_list = list(self.user_events[user_id])
            
            # Get factor explainability
            factor_data = self.risk_consolidator.get_factor_explainability(risk_factors)
            
            # Create case if risk is elevated
            case = self.case_creator.create_case(
                unified_risk,
                factor_data,
                events_list
            )
            
            if case:
                print(f"[CASE CREATED] user={user_id}, risk={unified_risk.score}")
                logger.info(f"[S6 FINAL] user={user_id}, risk_score={unified_risk.score:.2f}, band={unified_risk.band.value}")
                
                # Publish case to audit topic
                published = self.producer.publish_case(case)
                if published:
                    self.cases_created += 1
                    logger.info(f"Published audit case {case.case_id} for user {user_id} "
                               f"(risk: {case.risk_score}, band: {case.risk_band.value})")
            else:
                print(f"[DEBUG] No case created for user={user_id}, risk={unified_risk.score}")
            
            # Generate visualization periodically
            if self.config.enable_visualization and self.viz_engine.should_plot(user_id):
                with self.state_lock:
                    events_to_plot = [{"timestamp": e["timestamp"], "intent": e["intent_factor"]} for e in self.user_events[user_id]]
                self.viz_engine.plot_user_intent(user_id, events_to_plot)
            
            # Continuous JSON Storage (Persist)
            if self.processed_count % 5 == 0:
                self._persist_baseline_state()
            
            self.processed_count += 1
            
        except Exception as e:
            logger.error(f"Error processing message: {e}", exc_info=True)
            
    def _persist_baseline_state(self):
        """Save baseline model state to JSON."""
        try:
            dump_data = {}
            for uid, store in self.baseline_model.baseline_store.items():
                # Get the latest risk from history if needed, we'll just evaluate quickly
                # Or just store what is requested
                dump_data[uid] = {
                    "baseline": {
                        "mean_intent": store["mean_intent"],
                        "std_intent": store["std_intent"],
                        "phase_counts": dict(store["phase_counts"])
                    },
                    "history": list(store["history"]),
                    "latest_risk": "UNKNOWN" # Or we can fetch from events
                }
            
            os.makedirs(os.path.dirname(self.config.baseline_persistence_path), exist_ok=True)
            with open(self.config.baseline_persistence_path, 'w') as f:
                json.dump(dump_data, f, indent=2)
            print("BASELINE SAVED:", len(dump_data))
        except Exception as e:
            logger.error(f"Failed to persist baseline state: {e}")
    
    def _perform_maintenance(self):
        """Perform periodic maintenance tasks."""
        current_time = time.time()
        
        # Cleanup every configured interval
        if current_time - self.last_cleanup >= (self.config.cleanup_interval_hours * 3600):
            try:
                # Clean old cases
                self.case_creator.cleanup_old_cases()
                
                # Clean old events
                cutoff_time = current_time - (7 * 24 * 3600)  # 7 days
                with self.state_lock:
                    for user_id in list(self.user_events.keys()):
                        events = self.user_events[user_id]
                        self.user_events[user_id] = deque([
                            event for event in events 
                            if event["timestamp"] > cutoff_time
                        ], maxlen=50)
                        
                        if not self.user_events[user_id]:
                            del self.user_events[user_id]
                    
                    # Clean old risk history
                    for user_id in list(self.user_risk_history.keys()):
                        history = self.user_risk_history[user_id]
                        self.user_risk_history[user_id] = [
                            score for score in history 
                            if score.timestamp > cutoff_time
                        ]
                        
                        if not self.user_risk_history[user_id]:
                            del self.user_risk_history[user_id]
                
                self.last_cleanup = current_time
                logger.info("Completed periodic maintenance cleanup")
                
            except Exception as e:
                logger.error(f"Error during maintenance: {e}")
    
    def _log_statistics(self):
        """Log processing statistics."""
        runtime = time.time() - self.start_time if hasattr(self, 'start_time') else 0
        
        stats = {
            "processed_messages": self.processed_count,
            "cases_created": self.cases_created,
            "runtime_seconds": runtime,
            "active_users": len(self.user_events),
            "case_creation_rate": self.cases_created / runtime if runtime > 0 else 0
        }
        
        if runtime > 0:
            stats["messages_per_second"] = self.processed_count / runtime
        
        logger.info(f"Stats: {stats}")
    
    def stop(self):
        """Stop consumer gracefully."""
        logger.info("Stopping Stage-6 consumer...")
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
            
            # Log final statistics
            self._log_statistics()
            
        except Exception as e:
            logger.error(f"Error during cleanup: {e}")
        
        logger.info("Stage-6 consumer stopped")
    
    def get_user_risk_summary(self, user_id: str) -> Dict[str, Any]:
        """Get risk summary for a specific user."""
        with self.state_lock:
            risk_history = list(self.user_risk_history.get(user_id, []))
        
        if not risk_history:
            return {"user_id": user_id, "status": "no_data"}
        
        latest_score = risk_history[-1]
        avg_score = sum(score.score for score in risk_history) / len(risk_history)
        max_score = max(score.score for score in risk_history)
        
        return {
            "user_id": user_id,
            "latest_score": latest_score.score,
            "latest_band": latest_score.band.value,
            "average_score": round(avg_score, 2),
            "max_score": max_score,
            "assessment_count": len(risk_history),
            "first_assessment": risk_history[0].timestamp,
            "latest_assessment": latest_score.timestamp
        }
    
    def get_all_user_summaries(self) -> List[Dict[str, Any]]:
        """Get risk summaries for all users."""
        with self.state_lock:
            user_ids = list(self.user_risk_history.keys())
        return [self.get_user_risk_summary(user_id) for user_id in user_ids]
