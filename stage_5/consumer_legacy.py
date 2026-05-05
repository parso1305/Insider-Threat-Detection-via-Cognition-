"""
Kafka consumer for Stage-5 behavioral phase events.

This module consumes behavioral_phase events from Stage-4 HMM and
forwards them to the trajectory analysis engine.

INPUT TOPIC: behavioral_phase
INPUT SCHEMA:
{
  "t": <timestamp>,
  "user": <user_id>,
  "state": <phase>,
  "state_probabilities": { ... },
  "log_likelihood": <float>
}
"""

import time
import threading
import logging
import json
import sys
import os
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

# Add parent directory to path for imports when run directly
if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stage_5.short_window import ShortTermWindow, WindowFeatures
from stage_5.trajectory import TrajectoryAnalyzer, TrajectorySignal
from stage_5.intent_memory import IntentMemory
from stage_5.producer import Stage5Producer, ProducerConfig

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
    """Configuration for Stage-5 consumer."""
    bootstrap_servers: str = "127.0.0.1:9092"
    input_topic: str = "behavioral_phase"
    output_topic: str = "trajectory_signal"
    consumer_group: str = "stage-5-trajectory-analysis"
    window_minutes: int = 60
    poll_timeout_ms: int = 1000
    daily_update_hours: int = 24
    storage_path: str = "data/intent_memory.json"
    debug_emit: bool = False  # Debug mode for visibility

class Stage5Consumer:
    """
    Kafka consumer for behavioral phase events.
    
    Consumes phase observations from Stage-4 HMM and performs
    trajectory analysis with two-level memory model.
    """
    
    def __init__(self, config: ConsumerConfig):
        """Initialize consumer with configuration."""
        self.config = config
        
        # Core components
        self.short_window = ShortTermWindow(
            window_minutes=config.window_minutes,
            debug_mode=config.debug_emit
        )
        self.trajectory_analyzer = TrajectoryAnalyzer()
        self.intent_memory = IntentMemory(
            storage_path=config.storage_path,
            update_interval_hours=config.daily_update_hours
        )
        self.producer = Stage5Producer(ProducerConfig(
            bootstrap_servers=config.bootstrap_servers,
            output_topic=config.output_topic
        ))
        
        # Kafka components
        self.consumer = None
        
        # Thread management
        self.consumer_thread = None
        self.running = False
        
        # Daily update tracking
        self.last_daily_update = {}
        self.window_features_history = {}  # Per-user feature history
        
        # Statistics
        self.processed_count = 0
        self.start_time = time.time()
        
        logger.info("Initialized Stage-5 trajectory consumer")
        logger.info(f"Input topic: {config.input_topic}")
        logger.info(f"Output topic: {config.output_topic}")
        logger.info(f"Window size: {config.window_minutes} minutes")
    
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
    
    def safe_json_deserializer(m):
    """Safe JSON deserializer that handles malformed data."""
    if not m:
        return None
    
    try:
        return json.loads(m.decode('utf-8'))
    except Exception:
        return None
    
    def _initialize_components(self):
        """Initialize Kafka consumer and producer."""
        if not KAFKA_AVAILABLE:
            logger.error("Kafka not available - cannot start consumer")
            return
        
        try:
            # Initialize consumer with safe deserializer
            self.consumer = KafkaConsumer(
                self.config.input_topic,
                bootstrap_servers=self.config.bootstrap_servers,
                group_id=self.config.consumer_group,
                auto_offset_reset='latest',
                enable_auto_commit=True,
                value_deserializer=safe_json_deserializer,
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
    
    def start_consuming(self):
        """Start consuming messages in a separate thread."""
        if not self._check_kafka_availability():
            return
        
        self._initialize_components()
        
        self.running = True
        self.consumer_thread = threading.Thread(target=self._consume_loop, daemon=True)
        self.consumer_thread.start()
        
        logger.info("Stage-5 consumer started")
        
        # Wait for thread to finish (on shutdown)
        try:
            self.consumer_thread.join()
        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
            self.stop()
    
    def _consume_loop(self):
        """Main consumption loop."""
        logger.info("Starting trajectory analysis consumption loop")
        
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
                
                # Periodic cleanup and maintenance
                current_time = time.time()
                if current_time - self.start_time >= 300:  # Every 5 minutes
                    self._perform_maintenance()
                    self.start_time = current_time
                
        except Exception as e:
            logger.error(f"Error in consumption loop: {e}")
            raise
        
        finally:
            self._cleanup()
    
    def _process_message(self, message):
        """Process a single behavioral phase message."""
        try:
            # Skip invalid messages
            if message.value is None:
                logger.warning("Skipping invalid Kafka message")
                return
            
            # Extract message data
            user_id = message.key
            phase_data = message.value
            
            if not user_id or not phase_data:
                logger.warning("Invalid message format")
                return
            
            # Extract required fields
            timestamp = phase_data.get("t", time.time())
            phase = phase_data.get("state", "BENIGN_BASELINE")
            state_probabilities = phase_data.get("state_probabilities", {})
            
            # Normalize timestamp for testing (in debug mode)
            if self.config.debug_emit and timestamp < time.time() - 86400:
                # If timestamp is historical, use current time for testing
                timestamp = time.time()
                logger.debug(f"Normalized historical timestamp for {user_id}")
            
            # Add to short-term window
            window_features = self.short_window.add_observation(
                user_id=user_id,
                phase=phase,
                state_probabilities=state_probabilities,
                timestamp=timestamp
            )
            
            # FORCE trajectory emission in debug mode or when we have features
            if window_features and (self.config.debug_emit or window_features.window_size >= 2):
                # Get intent state
                intent_state = self.intent_memory.get_intent_state(user_id)
                
                # Analyze trajectory
                trajectory_signal = self.trajectory_analyzer.analyze_trajectory(
                    user_id=user_id,
                    window_features=window_features,
                    intent_state=intent_state
                )
                
                # Add debug flag if in debug mode
                if self.config.debug_emit:
                    trajectory_signal.debug = True
                
                # FORCE publish trajectory signal
                trajectory_data = {
                    "user": user_id,
                    "current_phase": window_features.current_phase,
                    "trajectory": trajectory_signal.trajectory,
                    "persistence_minutes": int(window_features.persistence_minutes),
                    "progression_speed": trajectory_signal.progression_speed,
                    "volatility": trajectory_signal.volatility,
                    "intent_score": trajectory_signal.intent_score,
                    "intent_confidence": trajectory_signal.intent_confidence,
                    "timestamp": time.time()
                }
                
                if self.config.debug_emit:
                    trajectory_data["debug"] = True
                
                # Publish directly
                published = self.producer.publish_trajectory_direct(trajectory_data)
                
                # Log trajectory computation and publication
                logger.info(f"User={user_id} | Trajectory={trajectory_signal.trajectory} | "
                           f"Published={published} | WindowSize={window_features.window_size}")
                
                # Store features for daily summary
                self._store_window_features(user_id, window_features)
                
                # Check for daily update
                self._check_daily_update(user_id, window_features)
            
            self.processed_count += 1
            
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def _store_window_features(self, user_id: str, features: WindowFeatures):
        """Store window features for daily summary."""
        if user_id not in self.window_features_history:
            self.window_features_history[user_id] = []
        
        self.window_features_history[user_id].append(features)
        
        # Keep only last 24 hours of features
        cutoff_time = time.time() - (24 * 3600)
        self.window_features_history[user_id] = [
            f for f in self.window_features_history[user_id]
            if f.current_phase and hasattr(f, 'timestamp') or True  # Simplified for now
        ][-1000:]  # Keep last 1000 entries
    
    def _check_daily_update(self, user_id: str, features: WindowFeatures):
        """Check if daily update is needed for user."""
        current_time = time.time()
        last_update = self.last_daily_update.get(user_id, 0)
        
        # Update every 24 hours
        if current_time - last_update >= (self.config.daily_update_hours * 3600):
            # Get user's feature history
            user_history = self.window_features_history.get(user_id, [])
            
            if user_history:
                # Create daily summary
                daily_summary = self.trajectory_analyzer.create_daily_summary(
                    user_id=user_id,
                    window_features_history=user_history
                )
                
                # Update intent memory
                self.intent_memory.update_intent(user_id, daily_summary)
                
                # Save to persistent storage
                self.intent_memory.save_to_storage()
                
                # Update last update time
                self.last_daily_update[user_id] = current_time
                
                logger.debug(f"Performed daily update for user {user_id}")
    
    def _perform_maintenance(self):
        """Perform periodic maintenance tasks."""
        try:
            # Cleanup expired users from short-term windows
            all_users = self.short_window.get_all_users()
            current_time = time.time()
            
            for user_id in all_users:
                # Check if user has recent activity
                user_stats = self.short_window.get_window_stats(user_id)
                if (user_stats.get("newest_timestamp") and 
                    current_time - user_stats["newest_timestamp"] > 3600):  # 1 hour
                    self.short_window.cleanup_user(user_id)
                    if user_id in self.window_features_history:
                        del self.window_features_history[user_id]
            
            # Cleanup expired intent states
            self.intent_memory.cleanup_expired_users()
            
            # Log statistics
            self._log_statistics()
            
        except Exception as e:
            logger.error(f"Error during maintenance: {e}")
    
    def _log_statistics(self):
        """Log processing statistics."""
        runtime = time.time() - self.start_time if hasattr(self, 'start_time') else 0
        
        stats = {
            "processed_messages": self.processed_count,
            "runtime_seconds": runtime,
            "active_users": self.short_window.get_user_count(),
            "intent_states": self.intent_memory.get_user_count()
        }
        
        if runtime > 0:
            stats["messages_per_second"] = self.processed_count / runtime
        
        logger.info(f"Stats: {stats}")
    
    def stop(self):
        """Stop the consumer gracefully."""
        logger.info("Stopping Stage-5 consumer...")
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
            
            # Save intent memory
            self.intent_memory.save_to_storage()
            
        except Exception as e:
            logger.error(f"Error during cleanup: {e}")
        
        logger.info("Stage-5 consumer stopped")
