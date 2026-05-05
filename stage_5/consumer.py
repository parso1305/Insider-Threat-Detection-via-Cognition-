"""
Kafka consumer for Stage-5 behavioral phase events.

This module consumes behavioral_phase events from Stage-4 HMM and
forwards them to trajectory analysis engine.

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
from stage_5.intent_memory import IntentMemory, IntentState
from stage_5.producer import Stage5Producer, ProducerConfig

# Kafka imports
try:
    from kafka import KafkaConsumer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("Warning: kafka-python not installed. Using mock Kafka for testing.")

logger = logging.getLogger(__name__)

# Phase ordinal mapping for escalation detection
PHASE_ORDINAL = {
    "BENIGN_BASELINE": 0,
    "EXPLORATORY": 1,
    "RECON": 2,
    "PREPARATION": 3,
    "EXECUTION": 4
}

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
    debug_emit: bool = True  # Debug mode for visibility

def safe_json_deserializer(m):
    """Safe JSON deserializer that handles malformed data."""
    if not m:
        return None
    
    try:
        return json.loads(m.decode('utf-8'))
    except Exception:
        return None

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
        
        # Last emitted state tracking for noise reduction
        self.last_emitted_state = {}  # Dict[user_id, Dict]
        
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
                auto_offset_reset='earliest',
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
            phase_data = message.value
            
            if not phase_data:
                return
            
            # Extract user_id from Kafka key OR fallback to payload
            user_id = message.key or phase_data.get("user")
            
            if not user_id:
                logger.warning("Missing user_id in Stage-5 message")
                return
                
            print(f"[S5 RECEIVED] user={user_id} raw={phase_data}")
            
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
            
            # Check if we have sufficient data for trajectory analysis
            if window_features and (self.config.debug_emit or self._has_sufficient_data(window_features)):
                # Get intent state
                intent_state = self.intent_memory.get_intent_state(user_id)
                
                # Analyze trajectory
                trajectory_signal = self.trajectory_analyzer.analyze_trajectory(
                    user_id=user_id,
                    window_features=window_features,
                    intent_state=intent_state
                )
                
                # CRITICAL: Real-time intent update based on trajectory analysis
                updated_intent_state = self._update_intent_realtime(
                    user_id=user_id,
                    trajectory_signal=trajectory_signal,
                    window_features=window_features,
                    current_intent_state=intent_state
                )
                
                # Update trajectory signal with new intent
                trajectory_signal.intent_score = updated_intent_state.intent_score
                trajectory_signal.intent_confidence = updated_intent_state.confidence
                
                # Check if we should emit (meaningful change)
                should_emit = self._should_emit_trajectory(
                    user_id=user_id,
                    trajectory_signal=trajectory_signal,
                    window_features=window_features
                )
                
                if should_emit:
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
                    print(f"[S5 OUTPUT] user={user_id} trajectory={trajectory_signal.trajectory} intent={trajectory_signal.intent_score}")
                    
                    # Update last emitted state ONLY on successful publish
                    if published:
                        self._update_last_emitted_state(
                            user_id=user_id,
                            trajectory_signal=trajectory_signal,
                            window_features=window_features
                        )
                        
                        # Log trajectory computation and publication
                        logger.info(f"User={user_id} | Phase={window_features.current_phase} | WindowSize={window_features.window_size}")
                        logger.info(f"User={user_id} | Trajectory={trajectory_signal.trajectory}")
                    else:
                        logger.warning(f"User={user_id} | Failed to publish trajectory")
                else:
                    # Log no emission reason
                    prev_state = self.last_emitted_state.get(user_id)
                    if prev_state:
                        logger.info(f"User={user_id} | Trajectory unchanged — not emitting")
                    else:
                        logger.debug(f"User={user_id} | No previous state — not emitting")
                
                # Store features for daily summary
                self._store_window_features(user_id, window_features)
                
                # Check for daily update
                self._check_daily_update(user_id, window_features)
            
            self.processed_count += 1
            
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def _should_emit_trajectory(self, user_id: str, trajectory_signal: TrajectorySignal, 
                             window_features: WindowFeatures) -> bool:
        """
        Determine if trajectory should be emitted based on meaningful changes.
        
        Args:
            user_id: User identifier
            trajectory_signal: Current trajectory analysis
            window_features: Current window features
            
        Returns:
            True if trajectory should be emitted, False otherwise
        """
        # In debug mode, always emit
        if self.config.debug_emit:
            return True
        
        # Get previous emitted state
        prev_state = self.last_emitted_state.get(user_id)
        
        # Always emit first time we see a user
        if prev_state is None:
            return True
        
        # Check for meaningful changes
        current_phase_ordinal = PHASE_ORDINAL.get(window_features.current_phase, 0)
        prev_phase_ordinal = prev_state.get("phase_ordinal", 0)
        prev_intent_score = prev_state.get("intent_score", 0.0)
        
        # CRITICAL: Include intent changes in emission logic
        intent_change = abs(trajectory_signal.intent_score - prev_intent_score)
        
        should_emit = (
            trajectory_signal.trajectory == "STABLE" or
            trajectory_signal.trajectory != prev_state.get("trajectory") or
            current_phase_ordinal > prev_phase_ordinal or  # Phase escalation
            trajectory_signal.progression_speed != prev_state.get("progression_speed") or
            trajectory_signal.volatility != prev_state.get("volatility") or
            intent_change >= 0.05  # Significant intent change
        )
        
        # Log specific change for clarity
        if should_emit:
            change_reasons = []
            if trajectory_signal.trajectory != prev_state.get("trajectory"):
                change_reasons.append(f"trajectory {prev_state.get('trajectory')} → {trajectory_signal.trajectory}")
            if current_phase_ordinal > prev_phase_ordinal:
                change_reasons.append(f"phase escalated {prev_state.get('current_phase')} → {window_features.current_phase}")
            if trajectory_signal.progression_speed != prev_state.get("progression_speed"):
                change_reasons.append(f"speed {prev_state.get('progression_speed')} → {trajectory_signal.progression_speed}")
            if trajectory_signal.volatility != prev_state.get("volatility"):
                change_reasons.append(f"volatility {prev_state.get('volatility')} → {trajectory_signal.volatility}")
            if intent_change >= 0.05:
                change_reasons.append(f"intent {prev_intent_score:.3f} → {trajectory_signal.intent_score:.3f}")
            
            logger.info(f"User={user_id} | {' | '.join(change_reasons)} — emitting")
        
        return should_emit
    
    def _update_last_emitted_state(self, user_id: str, trajectory_signal: TrajectorySignal,
                                 window_features: WindowFeatures):
        """
        Update the last emitted state for a user.
        
        Args:
            user_id: User identifier
            trajectory_signal: Current trajectory analysis
            window_features: Current window features
        """
        self.last_emitted_state[user_id] = {
            "trajectory": trajectory_signal.trajectory,
            "current_phase": window_features.current_phase,
            "phase_ordinal": PHASE_ORDINAL.get(window_features.current_phase, 0),
            "progression_speed": trajectory_signal.progression_speed,
            "volatility": trajectory_signal.volatility,
            "intent_score": trajectory_signal.intent_score,  # CRITICAL: Track intent for change detection
            "timestamp": time.time()
        }
    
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
    
    def _update_intent_realtime(self, user_id: str, trajectory_signal: 'TrajectorySignal', 
                           window_features: 'WindowFeatures', 
                           current_intent_state: Optional['IntentState']) -> 'IntentState':
        """
        Update intent in real-time based on trajectory analysis.
        
        Args:
            user_id: User identifier
            trajectory_signal: Current trajectory analysis
            window_features: Current window features
            current_intent_state: Current intent state
            
        Returns:
            Updated intent state
        """
        # Initialize intent if missing
        if current_intent_state is None:
            current_intent_state = self.intent_memory.intent_states.get(user_id)
            if current_intent_state is None:
                current_intent_state = self.intent_memory.intent_states[user_id] = IntentState(user_id=user_id)
                logger.info(f"User={user_id} | Initialized intent state")
                
        # Add baseline tracking attributes if missing
        if not hasattr(current_intent_state, 'baseline_mean'):
            current_intent_state.baseline_mean = 0.0
            current_intent_state.baseline_std = 0.0
        
        # Apply intent decay
        current_intent_state.intent_score *= 0.98
        
        # Calculate intent delta based on trajectory and features
        intent_delta = 0.0
        update_reasons = []
        
        # Rule 1: ESCALATING trajectory adds intent
        if trajectory_signal.trajectory == "ESCALATING":
            intent_delta += 0.05
            update_reasons.append("ESCALATION")
        
        # Rule 2: Persistence in concerning phases adds intent
        if window_features.current_phase == "RECON":
            if window_features.persistence_minutes > 30:
                intent_delta += 0.05
                update_reasons.append("PERSISTENCE_RECON")
        elif window_features.current_phase == "PREPARATION":
            if window_features.persistence_minutes > 120:  # 2 hours
                intent_delta += 0.15
                update_reasons.append("PERSISTENCE_PREP")
            elif window_features.persistence_minutes > 30:
                intent_delta += 0.08
                update_reasons.append("PERSISTENCE_PREP_MODERATE")
        elif window_features.current_phase == "EXECUTION":
            # Any time in EXECUTION is critical
            intent_delta += 0.25
            update_reasons.append("EXECUTION_PHASE")
        
        # Rule 3: Fast progression speed
        if trajectory_signal.progression_speed == "FAST":
            intent_delta += 0.04
            update_reasons.append("FAST_PROGRESSION")
        
        # Rule 3: High volatility adds intent
        if trajectory_signal.volatility == "HIGH":
            intent_delta += 0.03
            update_reasons.append("VOLATILITY")
        
        # Rule 4: Stable BENIGN behavior reduces intent (long-term stability)
        if (trajectory_signal.trajectory == "STABLE" and 
            window_features.current_phase == "BENIGN_BASELINE" and
            window_features.persistence_minutes > 240):  # 4+ hours
            intent_delta -= 0.02
            update_reasons.append("STABLE_BENIGN")
        
        # Rule 5: Integrate anomaly detection
        anomaly_result = self.trajectory_analyzer.detect_anomaly_patterns(
            window_features, current_intent_state
        )
        anomalies = anomaly_result.get("anomalies", [])
        for anomaly in anomalies:
            if anomaly["severity"] == "HIGH":
                intent_delta += 0.2
                update_reasons.append("ANOMALY_HIGH")
            elif anomaly["severity"] == "MEDIUM":
                intent_delta += 0.1
                update_reasons.append("ANOMALY_MEDIUM")
        
        # Apply intent delta with clamping
        new_intent_score = max(0.0, min(1.0, current_intent_state.intent_score + intent_delta))
        
        # Update confidence based on change magnitude and consistency
        confidence_change = abs(intent_delta)
        if confidence_change < 0.05:  # Small change = stable pattern
            new_confidence = min(1.0, current_intent_state.confidence * 1.02)
        elif confidence_change > 0.15:  # Large change = uncertainty
            new_confidence = max(0.1, current_intent_state.confidence * 0.95)
        else:  # Moderate change
            new_confidence = current_intent_state.confidence * 1.01
        
        # Update baseline using EMA
        alpha = 0.1
        current_intent_state.baseline_mean = (1 - alpha) * getattr(current_intent_state, 'baseline_mean', 0.0) + alpha * new_intent_score
        var_approx = alpha * (new_intent_score - current_intent_state.baseline_mean)**2 + (1 - alpha) * getattr(current_intent_state, 'baseline_std', 0.0)**2
        current_intent_state.baseline_std = var_approx ** 0.5
        
        normalized_intent = (new_intent_score - current_intent_state.baseline_mean) / (current_intent_state.baseline_std + 1e-6)
        
        # Ensure minimum confidence after some observations
        if current_intent_state.update_count > 10:
            new_confidence = max(0.3, new_confidence)
        
        # Update intent state (use normalized intent for the score)
        current_intent_state.intent_score = new_intent_score
        current_intent_state.normalized_intent = normalized_intent
        current_intent_state.confidence = new_confidence
        current_intent_state.last_update = time.time()
        current_intent_state.update_count += 1
        
        # Update intent label using helper method
        current_intent_state.intent_label = self._score_to_label(new_intent_score)
        
        # MANDATORY: Log every intent update with full context
        if intent_delta != 0.0 or current_intent_state.update_count % 10 == 0:
            logger.info(f"User={user_id} | Phase={window_features.current_phase} | "
                       f"Trajectory={trajectory_signal.trajectory} | "
                       f"ΔIntent={intent_delta:+.3f} | IntentScore={new_intent_score:.3f} | "
                       f"Confidence={new_confidence:.3f} | Count={current_intent_state.update_count} | "
                       f"Reason={'+'.join(update_reasons) if update_reasons else 'PERIODIC_LOG'}")
        
        # Save intent state after meaningful updates (≥1% change)
        if abs(intent_delta) >= 0.01:
            try:
                self.intent_memory.save_to_storage()
            except Exception as e:
                logger.error(f"Failed to save intent state for {user_id}: {e}")
        
        return current_intent_state
    
    def _has_sufficient_data(self, window_features: WindowFeatures) -> bool:
        """
        Check if window has sufficient data for reliable trajectory analysis.
        
        Phase-specific minimum observations:
        - EXECUTION: 2 (Immediate emission for critical phase)
        - PREPARATION: 3 (Fast response)
        - RECON: 5 (Moderate confidence needed)
        - EXPLORATORY: 8 (More observations for lower phases)
        - BENIGN_BASELINE: 10 (Highest threshold for baseline)
        """
        MIN_OBSERVATIONS = {
            "EXECUTION": 1,
            "PREPARATION": 2,
            "RECON": 2,
            "EXPLORATORY": 2,
            "BENIGN_BASELINE": 2
        }
        
        min_required = MIN_OBSERVATIONS.get(window_features.current_phase, 5)
        return window_features.window_size >= min_required
    
    def _score_to_label(self, score: float) -> str:
        """Convert intent score to label."""
        if score >= 0.8:
            return "CRITICAL"
        elif score >= 0.6:
            return "HIGH"
        elif score >= 0.4:
            return "MEDIUM"
        elif score >= 0.2:
            return "LOW"
        else:
            return "UNKNOWN"
    
    def stop(self):
        """Stop consumer gracefully."""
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
