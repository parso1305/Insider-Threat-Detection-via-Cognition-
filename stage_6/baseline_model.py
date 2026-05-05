import numpy as np
from collections import defaultdict, deque
import logging

logger = logging.getLogger(__name__)

class BaselineModel:
    """
    Per-user baseline model for intent deviation detection.
    Maintains a rolling history of intent scores and computes deviations.
    """
    
    def __init__(self, history_size: int = 100):
        self.history_size = history_size
        self.baseline_store = defaultdict(lambda: {
            "mean_intent": 0.0,
            "std_intent": 0.0,
            "phase_counts": defaultdict(int),
            "history": deque(maxlen=history_size)
        })
        
    def update_and_evaluate(self, user_id: str, current_intent: float, phase: str) -> dict:
        store = self.baseline_store[user_id]
        
        # Track phase
        store["phase_counts"][phase] += 1
        
        # Append to history
        store["history"].append(current_intent)
        
        # Compute baseline with exponential decay weights
        intent_values = np.array(list(store["history"]))
        
        if len(intent_values) > 1:
            weights = np.exp(np.linspace(-1., 0., len(intent_values)))
            weights /= weights.sum()
            mean_intent = float(np.average(intent_values, weights=weights))
            variance = np.average((intent_values - mean_intent)**2, weights=weights)
            std_intent = float(np.sqrt(variance))
        else:
            mean_intent = float(np.mean(intent_values))
            std_intent = 0.0
        
        store["mean_intent"] = mean_intent
        store["std_intent"] = std_intent
        
        # Require minimum history
        min_history = 3
        if len(intent_values) < min_history:
            return {
                "mean_intent": mean_intent,
                "std_intent": std_intent,
                "deviation": 0.0,
                "risk": "LOW",
                "history_size": len(intent_values)
            }
        
        # Stabilize standard deviation for small samples
        stable_std_intent = max(std_intent, 0.1)
        
        # Compute deviation
        deviation = (current_intent - mean_intent) / stable_std_intent
        
        # Assign risk with RELAXED thresholds
        if deviation > 1.5:
            risk = "HIGH"
        elif deviation > 0.8:
            risk = "MEDIUM"
        else:
            risk = "LOW"
            
        return {
            "mean_intent": mean_intent,
            "std_intent": std_intent,
            "deviation": deviation,
            "risk": risk,
            "history_size": len(intent_values)
        }
        
    def get_user_state(self, user_id: str) -> dict:
        store = self.baseline_store[user_id]
        return {
            "mean_intent": store["mean_intent"],
            "std_intent": store["std_intent"],
            "phase_counts": dict(store["phase_counts"])
        }
