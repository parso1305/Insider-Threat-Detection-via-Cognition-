"""
Trajectory analysis and pattern detection engine.

This module combines short-term window features with long-term intent
to produce trajectory signals and behavioral pattern analysis.

TRAJECTORY CLASSIFICATIONS:
- ESCALATING: Progressive phase advancement
- STABLE: Consistent behavior patterns
- FLUCTUATING: Oscillating between phases

PROGRESSION SPEED:
- FAST: Rapid phase changes
- NORMAL: Expected progression rate
- SLOW: Gradual changes

VOLATILITY:
- LOW: Few phase changes
- HIGH: Frequent phase transitions
"""

import time
from typing import Dict, Optional, Any, Tuple
from dataclasses import dataclass
import logging

from .short_window import WindowFeatures
from .intent_memory import IntentState

logger = logging.getLogger(__name__)

@dataclass
class TrajectorySignal:
    """Complete trajectory signal output."""
    user: str
    current_phase: str
    trajectory: str  # ESCALATING | STABLE | FLUCTUATING
    persistence_minutes: float
    progression_speed: str  # FAST | NORMAL | SLOW
    volatility: str  # LOW | HIGH
    intent_score: float
    intent_confidence: float
    timestamp: float
    anomalies: list = None  # Anomaly detection results
    risk_level: str = "LOW"  # Overall risk level from anomaly detection
    debug: bool = False  # Debug mode tracking
    
    def __post_init__(self):
        if self.anomalies is None:
            self.anomalies = []

class TrajectoryAnalyzer:
    """
    Trajectory analysis engine that combines short-term patterns
    with long-term intent to produce behavioral trajectory signals.
    """
    
    def __init__(self):
        """Initialize trajectory analyzer."""
        # Analysis thresholds
        self.escalation_threshold = 0.5  # Minimum phase progression for escalating
        self.fluctuation_threshold = 4    # Minimum phase changes for fluctuating
        self.fast_progression_threshold = 0.05  # Phase change per minute
        self.high_volatility_threshold = 6     # Phase changes per window
        self.escalation_persistence_min = 5.0 # Minimum persistence minutes for escalating
        
        logger.info("Initialized trajectory analyzer")
    
    def analyze_trajectory(self, 
                         user_id: str,
                         window_features: WindowFeatures,
                         intent_state: Optional[IntentState] = None) -> TrajectorySignal:
        """
        Analyze user trajectory from window features and intent state.
        
        Args:
            user_id: User identifier
            window_features: Short-term window features
            intent_state: Long-term intent state (optional)
            
        Returns:
            Complete trajectory signal
        """
        # Determine trajectory classification
        trajectory = self._classify_trajectory(window_features)
        
        # Determine progression speed
        progression_speed = self._classify_progression_speed(window_features)
        
        # Determine volatility
        volatility = self._classify_volatility(window_features)
        
        # Get intent information
        intent_score = intent_state.intent_score if intent_state else 0.0
        intent_confidence = intent_state.confidence if intent_state else 0.0
        
        # Create trajectory signal
        signal = TrajectorySignal(
            user=user_id,
            current_phase=window_features.current_phase,
            trajectory=trajectory,
            persistence_minutes=window_features.persistence_minutes,
            progression_speed=progression_speed,
            volatility=volatility,
            intent_score=intent_score,
            intent_confidence=intent_confidence,
            timestamp=time.time(),
            debug=getattr(self, 'debug_mode', False)  # Set debug flag if available
        )
        
        # CRITICAL: Integrate anomaly detection (previously dead code)
        anomaly_result = self.detect_anomaly_patterns(window_features, intent_state)
        signal.anomalies = anomaly_result.get("anomalies", [])
        signal.risk_level = anomaly_result.get("risk_level", "LOW")
        
        # Log significant trajectory changes
        self._log_trajectory_change(signal)
        logger.info(f"Trajectory decision: {trajectory} | Momentum={self._calculate_momentum(window_features):.3f}")
        
        return signal
    
    def _classify_trajectory(self, features: WindowFeatures) -> str:
        """
        Classify trajectory pattern from window features.
        
        Args:
            features: Short-term window features
            
        Returns:
            Trajectory classification
        """
        # Calculate momentum for directional filtering
        momentum = self._calculate_momentum(features)
        
        # Calculate cumulative progression
        cumulative_progression = features.phase_progression + features.acceleration
        if getattr(features, 'confidence', 0.0) > 0.7:
            cumulative_progression *= 1.5  # amplify progression effect
            
        # Check for escalating behavior (requires positive momentum and persistence)
        if (cumulative_progression >= self.escalation_threshold and 
            features.persistence_minutes >= self.escalation_persistence_min and
            features.regression_count == 0 and
            momentum > 0.05):  # Require positive directional movement
            return "ESCALATING"
        
        # Check for fluctuating behavior (requires volatility without strong momentum)
        if features.volatility >= self.fluctuation_threshold and abs(momentum) < 0.1:
            # Only flag as concerning if involving high-risk phases
            if features.max_phase >= 2:  # RECON or above
                return "FLUCTUATING"
            else:
                return "STABLE"  # Volatility in low phases is normal
        
        # Reduce stability bias
        if abs(momentum) > 0.02:
            return "ESCALATING" if momentum > 0 else "FLUCTUATING"
            
        return "STABLE"
    
    def _calculate_momentum(self, window_features: WindowFeatures) -> float:
        """
        Calculate behavioral momentum (directional velocity).
        
        Positive momentum = escalation
        Negative momentum = de-escalation
        Near-zero = stable or oscillating
        
        Args:
            window_features: Short-term window features
            
        Returns:
            Momentum score (positive for escalation, negative for de-escalation)
        """
        if window_features.window_size < 3:
            return 0.0
        
        # Momentum approximation from acceleration and progression
        # Positive acceleration + positive progression = strong escalation
        momentum = (window_features.phase_progression * 0.6 + 
                    window_features.acceleration * 0.4)
        
        return momentum
    
    def _classify_progression_speed(self, features: WindowFeatures) -> str:
        """
        Classify progression speed from acceleration and phase changes.
        
        Args:
            features: Short-term window features
            
        Returns:
            Progression speed classification
        """
        # Use absolute acceleration for speed classification
        abs_acceleration = abs(features.acceleration)
        
        if abs_acceleration >= self.fast_progression_threshold:
            return "FAST"
        elif abs_acceleration >= 0.01:  # Minimum threshold for normal
            return "NORMAL"
        else:
            return "SLOW"
    
    def _classify_volatility(self, features: WindowFeatures) -> str:
        """
        Classify volatility from phase change frequency.
        
        Args:
            features: Short-term window features
            
        Returns:
            Volatility classification
        """
        if features.volatility >= self.high_volatility_threshold:
            return "HIGH"
        else:
            return "LOW"
    
    def _log_trajectory_change(self, signal: TrajectorySignal):
        """Log significant trajectory changes."""
        # Only log interesting trajectories
        if (signal.trajectory == "ESCALATING" or 
            signal.intent_score > 0.7 or
            signal.persistence_minutes > 30):
            
            logger.info(f"User={signal.user} | Phase={signal.current_phase} | "
                       f"Trajectory={signal.trajectory} | "
                       f"Persistence={signal.persistence_minutes:.0f}m | "
                       f"IntentScore={signal.intent_score:.2f}")
    
    def create_daily_summary(self, 
                           user_id: str,
                           window_features_history: list) -> Dict[str, Any]:
        """
        Create daily behavior summary from window features history.
        
        Args:
            user_id: User identifier
            window_features_history: List of window features over time
            
        Returns:
            Daily behavior summary
        """
        if not window_features_history:
            return {
                "user_id": user_id,
                "max_phase": 0,
                "recon_minutes": 0,
                "prep_minutes": 0,
                "spike_count": 0,
                "regressions": 0,
                "total_observations": 0
            }
        
        # Aggregate metrics from history
        max_phase = max(f.max_phase for f in window_features_history)
        
        # Sum time in risky phases
        recon_minutes = sum(
            f.persistence_minutes for f in window_features_history 
            if f.current_phase in ["RECON"]
        )
        prep_minutes = sum(
            f.persistence_minutes for f in window_features_history 
            if f.current_phase in ["PREPARATION", "EXECUTION"]
        )
        
        # Count spikes and regressions
        spike_count = sum(
            1 for f in window_features_history 
            if abs(f.acceleration) >= self.fast_progression_threshold
        )
        total_regressions = sum(f.regression_count for f in window_features_history)
        
        # Total observations
        total_observations = sum(f.window_size for f in window_features_history)
        
        return {
            "user_id": user_id,
            "max_phase": max_phase,
            "recon_minutes": recon_minutes,
            "prep_minutes": prep_minutes,
            "spike_count": spike_count,
            "regressions": total_regressions,
            "total_observations": total_observations
        }
    
    def get_trajectory_statistics(self, 
                               recent_signals: list) -> Dict[str, Any]:
        """
        Get statistics from recent trajectory signals.
        
        Args:
            recent_signals: List of recent trajectory signals
            
        Returns:
            Trajectory statistics
        """
        if not recent_signals:
            return {
                "total_signals": 0,
                "trajectory_distribution": {},
                "avg_persistence": 0.0,
                "avg_intent_score": 0.0
            }
        
        # Trajectory distribution
        trajectory_dist = {}
        total_persistence = 0.0
        total_intent = 0.0
        
        for signal in recent_signals:
            traj = signal.trajectory
            trajectory_dist[traj] = trajectory_dist.get(traj, 0) + 1
            total_persistence += signal.persistence_minutes
            total_intent += signal.intent_score
        
        return {
            "total_signals": len(recent_signals),
            "trajectory_distribution": trajectory_dist,
            "avg_persistence": total_persistence / len(recent_signals),
            "avg_intent_score": total_intent / len(recent_signals)
        }
    
    def detect_anomaly_patterns(self, 
                              window_features: WindowFeatures,
                              intent_state: Optional[IntentState] = None) -> Dict[str, Any]:
        """
        Detect anomalous behavioral patterns.
        
        Args:
            window_features: Short-term window features
            intent_state: Long-term intent state
            
        Returns:
            Anomaly detection results
        """
        anomalies = []
        
        # Rapid escalation
        if (window_features.phase_progression >= 2.0 and 
            window_features.acceleration > 0.2):
            anomalies.append({
                "type": "RAPID_ESCALATION",
                "severity": "HIGH",
                "description": "Fast phase progression detected"
            })
        
        # High volatility with high intent
        if (window_features.volatility >= self.high_volatility_threshold and 
            intent_state and intent_state.intent_score > 0.6):
            anomalies.append({
                "type": "VOLATILE_HIGH_INTENT",
                "severity": "MEDIUM",
                "description": "High volatility with elevated intent"
            })
        
        # Long persistence in high phases
        if (window_features.persistence_minutes > 120 and  # 2 hours
            window_features.max_phase >= 3):  # PREPARATION or EXECUTION
            anomalies.append({
                "type": "EXTENDED_PERSISTENCE",
                "severity": "MEDIUM",
                "description": "Extended time in high-risk phases"
            })
        
        return {
            "anomalies": anomalies,
            "anomaly_count": len(anomalies),
            "risk_level": self._calculate_risk_level(anomalies)
        }
    
    def _calculate_risk_level(self, anomalies: list) -> str:
        """Calculate overall risk level from anomalies."""
        if not anomalies:
            return "LOW"
        
        high_severity = sum(1 for a in anomalies if a["severity"] == "HIGH")
        medium_severity = sum(1 for a in anomalies if a["severity"] == "MEDIUM")
        
        if high_severity > 0:
            return "HIGH"
        elif medium_severity >= 2:
            return "MEDIUM"
        elif medium_severity > 0:
            return "LOW-MEDIUM"
        else:
            return "LOW"
