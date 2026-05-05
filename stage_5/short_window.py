"""
Short-term sliding window for behavioral pattern detection.

This module implements per-user sliding windows to detect recent behavior
changes, spikes, and transitions in behavioral phases.

PHASE MAPPING:
- BENIGN_BASELINE = 0
- EXPLORATORY = 1  
- RECON = 2
- PREPARATION = 3
- EXECUTION = 4
"""

import time
from typing import Dict, List, Optional, Any, Tuple
from collections import deque
from dataclasses import dataclass, field
import logging

logger = logging.getLogger(__name__)

# Phase ordinal mapping for progression analysis
PHASE_ORDINAL = {
    "BENIGN_BASELINE": 0,
    "EXPLORATORY": 1,
    "RECON": 2,
    "PREPARATION": 3,
    "EXECUTION": 4
}

@dataclass
class PhaseEntry:
    """Single phase observation entry in sliding window."""
    timestamp: float
    phase: str
    confidence: float
    ordinal: int = field(init=False)
    
    def __post_init__(self):
        self.ordinal = PHASE_ORDINAL.get(self.phase, 0)

@dataclass
class WindowFeatures:
    """Computed features from sliding window."""
    phase_progression: float  # Net phase change
    persistence_minutes: float  # Time at same/higher phase
    acceleration: float  # Δphase / Δtime (spike detection)
    regression_count: int  # Backward transitions
    volatility: int  # Number of phase changes
    max_phase: int  # Highest phase reached
    current_phase: str  # Most recent phase
    window_size: int  # Number of entries in window
    confidence: float = 0.0  # Confidence of the most recent phase

class ShortTermWindow:
    """
    Per-user sliding window for short-term behavioral pattern detection.
    
    Maintains rolling windows of phase observations and computes
    features for trajectory analysis.
    """
    
    def __init__(self, window_minutes: int = 60, max_entries: int = 1000, debug_mode: bool = False):
        """
        Initialize sliding window.
        
        Args:
            window_minutes: Time window in minutes (default: 60)
            max_entries: Maximum entries per user (default: 1000)
            debug_mode: Debug mode for testing (default: False)
        """
        self.window_minutes = window_minutes
        self.max_entries = max_entries
        self.debug_mode = debug_mode
        
        # Per-user sliding windows
        self.windows: Dict[str, deque] = {}
        
        logger.info(f"Initialized short-term windows: {window_minutes}min, max {max_entries} entries, debug={debug_mode}")
    
    def add_observation(self, user_id: str, phase: str, 
                       state_probabilities: Dict[str, float], 
                       timestamp: float) -> Optional[WindowFeatures]:
        """
        Add new phase observation to user's sliding window.
        
        Args:
            user_id: User identifier
            phase: Current behavioral phase
            state_probabilities: Phase probability distribution
            timestamp: Event timestamp
            
        Returns:
            Computed window features if window has enough data, None otherwise
        """
        # Calculate confidence as max probability
        confidence = max(state_probabilities.values())
        
        # Create phase entry
        entry = PhaseEntry(
            timestamp=timestamp,
            phase=phase,
            confidence=confidence
        )
        
        # Initialize user window if needed
        if user_id not in self.windows:
            self.windows[user_id] = deque(maxlen=self.max_entries)
            logger.debug(f"Created sliding window for user {user_id}")
        
        # Add entry to window
        self.windows[user_id].append(entry)
        
        # Clean old entries outside time window
        self._cleanup_window(user_id)
        
        # Compute features if we have enough data
        if len(self.windows[user_id]) >= 2:
            return self._compute_features(user_id)
        
        return None
    
    def _cleanup_window(self, user_id: str):
        """Remove entries outside time window."""
        if user_id not in self.windows:
            return
            
        window = self.windows[user_id]
        if not window:
            return
            
        # Use event time instead of wall-clock time
        latest_time = window[-1].timestamp
        
        # In debug mode, be more lenient with cleanup
        if self.debug_mode:
            # Only clean very old entries in debug mode
            cutoff_time = latest_time - (self.window_minutes * 60 * 2)  # 2x window
        else:
            cutoff_time = latest_time - (self.window_minutes * 60)
        
        # Remove old entries
        while window and window[0].timestamp < cutoff_time:
            window.popleft()
    
    def _compute_features(self, user_id: str) -> WindowFeatures:
        """
        Compute features from sliding window.
        
        Args:
            user_id: User identifier
            
        Returns:
            Computed window features
        """
        window = self.windows[user_id]
        if len(window) < 2:
            # Return default features for insufficient data
            return WindowFeatures(
                phase_progression=0.0,
                persistence_minutes=0.0,
                acceleration=0.0,
                regression_count=0,
                volatility=0,
                max_phase=0,
                current_phase="BENIGN_BASELINE",
                window_size=len(window),
                confidence=0.0
            )
        
        # Extract data for analysis
        timestamps = [entry.timestamp for entry in window]
        phases = [entry.phase for entry in window]
        ordinals = [entry.ordinal for entry in window]
        
        # Current phase (most recent)
        current_phase = phases[-1]
        current_ordinal = ordinals[-1]
        
        # Phase progression (net change)
        phase_progression = current_ordinal - ordinals[0]
        
        # Persistence: time spent at same or higher phase
        persistence_minutes = self._compute_persistence(window)
        
        # Acceleration: Δphase / Δtime (spike detection)
        acceleration = self._compute_acceleration(window)
        
        # Regression count: backward transitions
        regression_count = self._count_regressions(ordinals)
        
        # Volatility: number of phase changes
        volatility = self._count_phase_changes(phases)
        
        # Max phase reached
        max_phase = max(ordinals)
        
        return WindowFeatures(
            phase_progression=phase_progression,
            persistence_minutes=persistence_minutes,
            acceleration=acceleration,
            regression_count=regression_count,
            volatility=volatility,
            max_phase=max_phase,
            current_phase=current_phase,
            window_size=len(window),
            confidence=window[-1].confidence
        )
    
    def _compute_persistence(self, window: deque) -> float:
        """
        Compute time spent at same or higher phase.
        
        Args:
            window: Phase entries window
            
        Returns:
            Persistence time in minutes
        """
        if len(window) < 2:
            return 0.0
        
        # Start from most recent entry and work backwards
        current_ordinal = window[-1].ordinal
        persistence_time = 0.0
        
        for i in range(len(window) - 1, -1, -1):
            if window[i].ordinal >= current_ordinal:
                # Count time at same or higher phase
                if i > 0:
                    time_diff = window[i].timestamp - window[i-1].timestamp
                else:
                    time_diff = window[i].timestamp - (window[i].timestamp - 300)  # Assume 5min for first
                persistence_time += time_diff
            else:
                break  # Stop when we drop below current phase
        
        return persistence_time / 60.0  # Convert to minutes
    
    def _compute_acceleration(self, window: deque) -> float:
        """
        Compute acceleration (Δphase / Δtime) for spike detection.
        
        Args:
            window: Phase entries window
            
        Returns:
            Acceleration value (phase change per minute)
        """
        if len(window) < 2:
            return 0.0
        
        # Use last 25% of window for recent acceleration
        recent_window_size = max(2, len(window) // 4)
        recent_entries = list(window)[-recent_window_size:]
        
        if len(recent_entries) < 2:
            return 0.0
        
        # Calculate phase change and time difference
        phase_change = recent_entries[-1].ordinal - recent_entries[0].ordinal
        time_diff = recent_entries[-1].timestamp - recent_entries[0].timestamp
        
        if time_diff <= 0:
            return 0.0
        
        return phase_change / (time_diff / 60.0)  # Phase change per minute
    
    def _count_regressions(self, ordinals: List[int]) -> int:
        """
        Count backward phase transitions.
        
        Args:
            ordinals: List of phase ordinal values
            
        Returns:
            Number of regressions
        """
        regressions = 0
        for i in range(1, len(ordinals)):
            if ordinals[i] < ordinals[i-1]:
                regressions += 1
        return regressions
    
    def _count_phase_changes(self, phases: List[str]) -> int:
        """
        Count phase changes in window.
        
        Args:
            phases: List of phase names
            
        Returns:
            Number of phase changes
        """
        changes = 0
        for i in range(1, len(phases)):
            if phases[i] != phases[i-1]:
                changes += 1
        return changes
    
    def get_window_stats(self, user_id: str) -> Dict[str, Any]:
        """
        Get statistics for user's sliding window.
        
        Args:
            user_id: User identifier
            
        Returns:
            Window statistics
        """
        if user_id not in self.windows:
            return {
                "user_id": user_id,
                "window_size": 0,
                "window_minutes": self.window_minutes,
                "oldest_timestamp": None,
                "newest_timestamp": None
            }
        
        window = self.windows[user_id]
        if not window:
            return {
                "user_id": user_id,
                "window_size": 0,
                "window_minutes": self.window_minutes,
                "oldest_timestamp": None,
                "newest_timestamp": None
            }
        
        return {
            "user_id": user_id,
            "window_size": len(window),
            "window_minutes": self.window_minutes,
            "oldest_timestamp": window[0].timestamp,
            "newest_timestamp": window[-1].timestamp,
            "phase_distribution": self._get_phase_distribution(window)
        }
    
    def _get_phase_distribution(self, window: deque) -> Dict[str, int]:
        """Get distribution of phases in window."""
        distribution = {}
        for entry in window:
            distribution[entry.phase] = distribution.get(entry.phase, 0) + 1
        return distribution
    
    def cleanup_user(self, user_id: str):
        """Remove user's sliding window."""
        if user_id in self.windows:
            del self.windows[user_id]
            logger.debug(f"Cleaned up sliding window for user {user_id}")
    
    def get_all_users(self) -> List[str]:
        """Get list of all users with windows."""
        return list(self.windows.keys())
    
    def get_user_count(self) -> int:
        """Get number of users with active windows."""
        return len(self.windows)
