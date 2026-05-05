"""
Long-term intent memory with persistent storage and decay.

This module implements persistent storage for user intent scores that
survive across restarts and update incrementally with exponential decay.

INTENT LABELS:
- UNKNOWN = 0
- LOW = 1
- MEDIUM = 2
- HIGH = 3
- CRITICAL = 4
"""

import time
import json
import os
from typing import Dict, Optional, Any, Tuple
from dataclasses import dataclass, asdict
from enum import Enum
import logging

logger = logging.getLogger(__name__)

class IntentLabel(Enum):
    """Intent severity labels."""
    UNKNOWN = 0
    LOW = 1
    MEDIUM = 2
    HIGH = 3
    CRITICAL = 4

@dataclass
class IntentState:
    """Per-user intent state with decay."""
    user_id: str
    intent_score: float = 0.0  # 0.0 to 1.0
    intent_label: str = "UNKNOWN"
    confidence: float = 0.0  # 0.0 to 1.0
    last_update: float = 0.0  # Unix timestamp
    daily_summary: Optional[Dict[str, Any]] = None
    update_count: int = 0
    
    def __post_init__(self):
        if self.last_update == 0.0:
            self.last_update = time.time()
        if self.daily_summary is None:
            self.daily_summary = {}

class IntentMemory:
    """
    Long-term intent memory with persistent storage and exponential decay.
    
    Maintains slowly evolving beliefs about user intent that persist
    across restarts and update incrementally.
    """
    
    def __init__(self, 
                 storage_path: str = "data/intent_memory.json",
                 decay_alpha: float = 0.95,
                 confidence_decay: float = 0.98,
                 update_interval_hours: int = 24,
                 long_inactivity_days: int = 30):
        """
        Initialize intent memory.
        
        Args:
            storage_path: Path to persistent storage file
            decay_alpha: Exponential decay factor (0.90-0.98)
            confidence_decay: Confidence decay factor
            update_interval_hours: Hours between daily updates
            long_inactivity_days: Days before intent expires
        """
        self.storage_path = storage_path
        self.decay_alpha = decay_alpha
        self.confidence_decay = confidence_decay
        self.update_interval_hours = update_interval_hours
        self.long_inactivity_days = long_inactivity_days
        
        # In-memory storage
        self.intent_states: Dict[str, IntentState] = {}
        
        # Ensure storage directory exists
        os.makedirs(os.path.dirname(storage_path), exist_ok=True)
        
        # Load existing data
        self._load_from_storage()
        
        logger.info(f"Initialized intent memory: storage={storage_path}, decay={decay_alpha}")
    
    def update_intent(self, user_id: str, daily_summary: Dict[str, Any]) -> IntentState:
        """
        Update user intent with daily summary using exponential decay.
        
        Args:
            user_id: User identifier
            daily_summary: Daily behavior summary
            
        Returns:
            Updated intent state
        """
        current_time = time.time()
        
        # Get or create user state
        if user_id not in self.intent_states:
            self.intent_states[user_id] = IntentState(user_id=user_id)
            logger.debug(f"Created intent state for user {user_id}")
        
        state = self.intent_states[user_id]
        
        # Compute today's intent score from daily summary
        intent_today = self._compute_daily_intent(daily_summary)
        
        # Apply exponential decay to long-term intent
        time_diff_hours = (current_time - state.last_update) / 3600.0
        
        if time_diff_hours >= self.update_interval_hours:
            # Update with decay
            decay_factor = self.decay_alpha ** (time_diff_hours / self.update_interval_hours)
            state.intent_score = (decay_factor * state.intent_score + 
                               (1 - decay_factor) * intent_today)
            
            # Update confidence based on stability
            confidence_change = abs(intent_today - state.intent_score)
            if confidence_change < 0.1:  # Stable
                state.confidence = min(1.0, state.confidence * 1.05)
            else:  # Oscillating
                state.confidence = max(0.1, state.confidence * self.confidence_decay)
            
            # Update label
            state.intent_label = self._score_to_label(state.intent_score)
            state.daily_summary = daily_summary
            state.last_update = current_time
            state.update_count += 1
            
            logger.debug(f"Updated intent for {user_id}: score={state.intent_score:.3f}, "
                       f"label={state.intent_label}, confidence={state.confidence:.3f}")
        
        return state
    
    def _compute_daily_intent(self, daily_summary: Dict[str, Any]) -> float:
        """
        Compute intent score from daily behavior summary.
        
        Args:
            daily_summary: Daily behavior summary
            
        Returns:
            Intent score (0.0 to 1.0)
        """
        # Extract features from daily summary
        max_phase = daily_summary.get("max_phase", 0)
        recon_minutes = daily_summary.get("recon_minutes", 0)
        prep_minutes = daily_summary.get("prep_minutes", 0)
        spike_count = daily_summary.get("spike_count", 0)
        regressions = daily_summary.get("regressions", 0)
        
        # Base score from maximum phase
        phase_score = max_phase / 4.0  # Normalize to 0-1
        
        # Time-based scoring (recon + prep activities)
        total_risk_minutes = recon_minutes + (prep_minutes * 1.5)  # Prep weighted higher
        time_score = min(1.0, total_risk_minutes / (24 * 60))  # Normalize by day minutes
        
        # Spike detection scoring
        spike_score = min(1.0, spike_count / 10.0)  # Normalize by expected spikes
        
        # Regression penalty
        regression_penalty = min(0.3, regressions / 20.0)  # Max 30% penalty
        
        # Combine scores with weights
        intent_score = (
            0.4 * phase_score +      # Phase progression
            0.3 * time_score +       # Time in risky phases
            0.2 * spike_score +      # Spike frequency
            0.1 * (1 - regression_penalty)  # Regression penalty (inverted)
        )
        
        return max(0.0, min(1.0, intent_score))
    
    def _score_to_label(self, score: float) -> str:
        """Convert intent score to label."""
        if score < 0.2:
            return "UNKNOWN"
        elif score < 0.4:
            return "LOW"
        elif score < 0.6:
            return "MEDIUM"
        elif score < 0.8:
            return "HIGH"
        else:
            return "CRITICAL"
    
    def get_intent_state(self, user_id: str) -> Optional[IntentState]:
        """
        Get current intent state for user.
        
        Args:
            user_id: User identifier
            
        Returns:
            Intent state or None if user doesn't exist
        """
        return self.intent_states.get(user_id)
    
    def cleanup_expired_users(self) -> int:
        """
        Remove users with long inactivity.
        
        Returns:
            Number of users cleaned up
        """
        current_time = time.time()
        expiry_seconds = self.long_inactivity_days * 24 * 3600
        
        expired_users = []
        for user_id, state in self.intent_states.items():
            if current_time - state.last_update > expiry_seconds:
                expired_users.append(user_id)
        
        for user_id in expired_users:
            del self.intent_states[user_id]
            logger.debug(f"Cleaned up expired intent state for user {user_id}")
        
        if expired_users:
            logger.info(f"Cleaned up {len(expired_users)} expired intent states")
        
        return len(expired_users)
    
    def _load_from_storage(self):
        """Load intent states from persistent storage."""
        try:
            if os.path.exists(self.storage_path):
                with open(self.storage_path, 'r') as f:
                    data = json.load(f)
                
                for user_id, state_data in data.items():
                    # Convert timestamps back to float
                    if 'last_update' in state_data:
                        state_data['last_update'] = float(state_data['last_update'])
                    
                    self.intent_states[user_id] = IntentState(**state_data)
                
                logger.info(f"Loaded {len(self.intent_states)} intent states from storage")
            else:
                logger.info("No existing intent storage found, starting fresh")
                
        except Exception as e:
            logger.error(f"Error loading intent storage: {e}")
            logger.info("Starting with empty intent memory")
    
    def save_to_storage(self):
        """Save intent states to persistent storage."""
        try:
            # Convert to serializable format
            data = {}
            for user_id, state in self.intent_states.items():
                data[user_id] = asdict(state)
            
            # Write to temporary file first
            temp_path = self.storage_path + ".tmp"
            with open(temp_path, 'w') as f:
                json.dump(data, f, indent=2)
            
            # Atomic rename
            os.rename(temp_path, self.storage_path)
            
            logger.debug(f"Saved {len(self.intent_states)} intent states to storage")
            
        except Exception as e:
            logger.error(f"Error saving intent storage: {e}")
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get intent memory statistics."""
        if not self.intent_states:
            return {
                "total_users": 0,
                "intent_distribution": {},
                "avg_confidence": 0.0,
                "avg_score": 0.0
            }
        
        # Intent distribution
        intent_dist = {}
        total_confidence = 0.0
        total_score = 0.0
        
        for state in self.intent_states.values():
            label = state.intent_label
            intent_dist[label] = intent_dist.get(label, 0) + 1
            total_confidence += state.confidence
            total_score += state.intent_score
        
        return {
            "total_users": len(self.intent_states),
            "intent_distribution": intent_dist,
            "avg_confidence": total_confidence / len(self.intent_states),
            "avg_score": total_score / len(self.intent_states),
            "storage_path": self.storage_path,
            "decay_alpha": self.decay_alpha
        }
    
    def get_all_users(self) -> Dict[str, IntentState]:
        """Get all intent states."""
        return self.intent_states.copy()
    
    def get_user_count(self) -> int:
        """Get number of users with intent states."""
        return len(self.intent_states)
