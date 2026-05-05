"""
Feedback Learning Module for Stage-7

Implements adaptive tuning based on audit verdicts with versioned updates.
"""

import time
import json
import os
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass
from enum import Enum
import logging
import copy

from .audit_engine import AuditDecision, VerdictType, Classification, Severity, PolicyRule

logger = logging.getLogger(__name__)

class UpdateType(Enum):
    """Types of learning updates."""
    WEIGHT_ADJUSTMENT = "weight_adjustment"
    THRESHOLD_TUNING = "threshold_tuning"
    BASELINE_UPDATE = "baseline_update"
    RULE_CREATION = "rule_creation"

@dataclass
class LearningUpdate:
    """Learning update with versioning."""
    update_id: str
    update_type: UpdateType
    timestamp: float
    version: int
    description: str
    changes: Dict[str, Any]
    confidence: float
    applied: bool = False

@dataclass
class FactorWeights:
    """Risk factor weights with versioning."""
    weights: Dict[str, float]
    version: int
    timestamp: float
    update_count: int = 0

class FeedbackLearner:
    """
    Adaptive learning system based on audit verdicts.
    
    Adjusts factor weights, updates role-based baselines,
    and tunes risk thresholds using controlled Bayesian updates.
    """
    
    def __init__(self, learning_config_path: Optional[str] = None):
        """
        Initialize feedback learner.
        
        Args:
            learning_config_path: Path for learning configuration storage
        """
        self.config_path = learning_config_path or os.getenv("LEARNING_CONFIG_PATH", "data/feedback_learning.json")
        
        # Current learning state
        self.current_version = 1
        self.factor_weights = FactorWeights(
            weights={
                "K": 0.25,  # Knowledge
                "U": 0.20,  # Urgency
                "I": 0.20,  # Intent
                "R": 0.15,  # Risk
                "P": 0.10,  # Persistence
                "T": 0.10   # Temporal
            },
            version=1,
            timestamp=time.time()
        )
        
        # Risk thresholds
        self.risk_thresholds = {
            "watchlist_min": 30.0,
            "suspicious_min": 60.0,
            "critical_min": 80.0
        }
        
        # Role-based baselines
        self.role_baselines = {
            "admin": {"base_risk": 0.3, "weight_multiplier": 1.2},
            "developer": {"base_risk": 0.2, "weight_multiplier": 1.0},
            "analyst": {"base_risk": 0.15, "weight_multiplier": 0.9},
            "user": {"base_risk": 0.1, "weight_multiplier": 0.8}
        }
        
        # Learning history
        self.learning_updates = []
        self.pending_updates = []
        
        # Bayesian update parameters
        self.learning_rate = 0.1  # Conservative learning rate
        self.confidence_threshold = 0.7  # Minimum confidence for learning
        
        # Load existing configuration
        self._load_learning_config()
        
        logger.info(f"Initialized feedback learner with config: {self.config_path}")
    
    def _load_learning_config(self):
        """Load existing learning configuration."""
        try:
            if os.path.exists(self.config_path):
                with open(self.config_path, 'r') as f:
                    config = json.load(f)
                
                # Load factor weights
                if "factor_weights" in config:
                    fw = config["factor_weights"]
                    self.factor_weights = FactorWeights(
                        weights=fw.get("weights", self.factor_weights.weights),
                        version=fw.get("version", 1),
                        timestamp=fw.get("timestamp", time.time()),
                        update_count=fw.get("update_count", 0)
                    )
                    self.current_version = fw.get("version", 1)
                
                # Load risk thresholds
                if "risk_thresholds" in config:
                    self.risk_thresholds.update(config["risk_thresholds"])
                
                # Load role baselines
                if "role_baselines" in config:
                    self.role_baselines.update(config["role_baselines"])
                
                # Load learning updates
                if "learning_updates" in config:
                    self.learning_updates = [
                        LearningUpdate(**update) for update in config["learning_updates"]
                    ]
                
                logger.info(f"Loaded learning config: version {self.current_version}, "
                           f"{len(self.learning_updates)} historical updates")
            else:
                logger.info("No existing learning config found - starting fresh")
                
        except Exception as e:
            logger.warning(f"Failed to load learning config: {e}")
    
    def _save_learning_config(self):
        """Save learning configuration atomically."""
        try:
            os.makedirs(os.path.dirname(self.config_path), exist_ok=True)
            
            config = {
                "version": self.current_version,
                "last_updated": time.time(),
                "factor_weights": {
                    "weights": self.factor_weights.weights,
                    "version": self.factor_weights.version,
                    "timestamp": self.factor_weights.timestamp,
                    "update_count": self.factor_weights.update_count
                },
                "risk_thresholds": self.risk_thresholds,
                "role_baselines": self.role_baselines,
                "learning_updates": [
                    {
                        "update_id": u.update_id,
                        "update_type": u.update_type.value if hasattr(u.update_type, "value") else u.update_type,
                        "timestamp": u.timestamp,
                        "version": u.version,
                        "description": u.description,
                        "changes": u.changes,
                        "confidence": u.confidence,
                        "applied": u.applied
                    }
                    for u in self.learning_updates
                ]
            }
            
            # Atomic write
            temp_file = self.config_path + ".tmp"
            with open(temp_file, 'w') as f:
                json.dump(config, f, indent=2)
            
            os.rename(temp_file, self.config_path)
            logger.debug("Saved learning configuration")
            
        except Exception as e:
            logger.error(f"Failed to save learning config: {e}")
    
    def process_verdict_feedback(self, audit_decision: AuditDecision, 
                              case_data: Dict[str, Any]) -> Optional[LearningUpdate]:
        """
        Process audit verdict for learning.
        
        Args:
            audit_decision: Audit decision with verdict
            case_data: Original case data
            
        Returns:
            Learning update if applicable
        """
        # Only learn from high-confidence decisions
        if audit_decision.confidence < self.confidence_threshold:
            logger.debug(f"Skipping learning from low-confidence decision: {audit_decision.confidence}")
            return None
        
        # Only learn from confirmed or false positive verdicts
        if audit_decision.verdict not in [VerdictType.CONFIRMED, VerdictType.FALSE_POSITIVE]:
            verdict_val = audit_decision.verdict.value if hasattr(audit_decision.verdict, "value") else audit_decision.verdict
            logger.debug(f"Skipping learning from verdict: {verdict_val}")
            return None
        
        # Generate learning update based on verdict
        update = self._generate_weight_update(audit_decision, case_data)
        
        if update:
            self.pending_updates.append(update)
            logger.info(f"Generated learning update {update.update_id}: {update.description}")
        
        return update
    
    def _generate_weight_update(self, audit_decision: AuditDecision, 
                            case_data: Dict[str, Any]) -> Optional[LearningUpdate]:
        """Generate weight update based on audit verdict."""
        risk_score = case_data.get("risk_score", 0.0)
        metadata = case_data.get("metadata", {})
        factors = metadata.get("risk_factors", {})
        
        if audit_decision.verdict == VerdictType.CONFIRMED:
            # Confirmed threats - increase weights for contributing factors
            return self._create_confirmed_update(factors, risk_score)
        
        elif audit_decision.verdict == VerdictType.FALSE_POSITIVE:
            # False positives - decrease weights for contributing factors
            return self._create_false_positive_update(factors, risk_score)
        
        return None
    
    def _create_confirmed_update(self, factors: Dict[str, float], 
                              risk_score: float) -> LearningUpdate:
        """Create learning update for confirmed threat."""
        # Identify top contributing factors
        top_factors = sorted(factors.items(), key=lambda x: x[1], reverse=True)[:3]
        
        # Calculate weight adjustments (increase for top factors)
        adjustments = {}
        for factor, value in top_factors:
            if value > 0.5:  # Significant factor
                adjustment = self.learning_rate * (1.0 - value)  # Larger adjustment for lower values
                adjustments[factor] = min(0.1, adjustment)  # Cap adjustment
        
        return LearningUpdate(
            update_id=f"WEIGHT_UPDATE_{int(time.time())}",
            update_type=UpdateType.WEIGHT_ADJUSTMENT,
            timestamp=time.time(),
            version=self.current_version + 1,
            description=f"Increase weights for confirmed threat factors: {list(adjustments.keys())}",
            changes={"weight_adjustments": adjustments, "risk_score": risk_score},
            confidence=0.8
        )
    
    def _create_false_positive_update(self, factors: Dict[str, float], 
                                  risk_score: float) -> LearningUpdate:
        """Create learning update for false positive."""
        # Identify contributing factors
        contributing_factors = {k: v for k, v in factors.items() if v > 0.3}
        
        # Calculate weight adjustments (decrease for contributing factors)
        adjustments = {}
        for factor, value in contributing_factors.items():
            adjustment = -self.learning_rate * value  # Decrease proportional to contribution
            adjustments[factor] = max(-0.1, adjustment)  # Cap adjustment
        
        return LearningUpdate(
            update_id=f"WEIGHT_UPDATE_{int(time.time())}",
            update_type=UpdateType.WEIGHT_ADJUSTMENT,
            timestamp=time.time(),
            version=self.current_version + 1,
            description=f"Decrease weights for false positive factors: {list(adjustments.keys())}",
            changes={"weight_adjustments": adjustments, "risk_score": risk_score},
            confidence=0.7
        )
    
    def apply_pending_updates(self, batch_size: int = 10) -> int:
        """
        Apply pending learning updates in batches.
        
        Args:
            batch_size: Number of updates to apply in this batch
            
        Returns:
            Number of updates applied
        """
        if not self.pending_updates:
            return 0
        
        # Take batch of updates
        batch = self.pending_updates[:batch_size]
        applied_count = 0
        
        for update in batch:
            try:
                if self._apply_learning_update(update):
                    update.applied = True
                    applied_count += 1
                    logger.info(f"Applied learning update {update.update_id}")
                else:
                    logger.warning(f"Failed to apply learning update {update.update_id}")
                    
            except Exception as e:
                logger.error(f"Error applying learning update {update.update_id}: {e}")
        
        # Move applied updates to history
        self.learning_updates.extend([u for u in batch if u.applied])
        self.pending_updates = [u for u in batch if not u.applied]
        
        # Save configuration after batch
        if applied_count > 0:
            self._save_learning_config()
        
        return applied_count
    
    def _apply_learning_update(self, update: LearningUpdate) -> bool:
        """Apply a single learning update."""
        try:
            if update.update_type == UpdateType.WEIGHT_ADJUSTMENT:
                return self._apply_weight_adjustment(update)
            elif update.update_type == UpdateType.THRESHOLD_TUNING:
                return self._apply_threshold_tuning(update)
            elif update.update_type == UpdateType.BASELINE_UPDATE:
                return self._apply_baseline_update(update)
            elif update.update_type == UpdateType.RULE_CREATION:
                return self._apply_rule_creation(update)
            else:
                utype_val = update.update_type.value if hasattr(update.update_type, "value") else update.update_type
                logger.warning(f"Unknown update type: {utype_val}")
                return False
                
        except Exception as e:
            logger.error(f"Error applying learning update: {e}")
            return False
    
    def _apply_weight_adjustment(self, update: LearningUpdate) -> bool:
        """Apply weight adjustment update."""
        adjustments = update.changes.get("weight_adjustments", {})
        
        # Apply adjustments to current weights
        new_weights = copy.deepcopy(self.factor_weights.weights)
        
        for factor, adjustment in adjustments.items():
            if factor in new_weights:
                new_weight = new_weights[factor] + adjustment
                # Ensure weights stay positive and reasonable
                new_weights[factor] = max(0.01, min(1.0, new_weight))
        
        # Normalize weights to sum to 1.0
        total_weight = sum(new_weights.values())
        if total_weight > 0:
            new_weights = {k: v/total_weight for k, v in new_weights.items()}
        
        # Update factor weights
        self.factor_weights = FactorWeights(
            weights=new_weights,
            version=update.version,
            timestamp=update.timestamp,
            update_count=self.factor_weights.update_count + 1
        )
        
        self.current_version = update.version
        
        logger.debug(f"Applied weight adjustment: {adjustments}")
        return True
    
    def _apply_threshold_tuning(self, update: LearningUpdate) -> bool:
        """Apply threshold tuning update."""
        tuning = update.changes.get("threshold_tuning", {})
        
        for threshold, value in tuning.items():
            if threshold in self.risk_thresholds:
                # Ensure thresholds stay in reasonable bounds
                if threshold == "watchlist_min":
                    self.risk_thresholds[threshold] = max(20.0, min(50.0, value))
                elif threshold == "suspicious_min":
                    self.risk_thresholds[threshold] = max(50.0, min(70.0, value))
                elif threshold == "critical_min":
                    self.risk_thresholds[threshold] = max(70.0, min(90.0, value))
        
        logger.debug(f"Applied threshold tuning: {tuning}")
        return True
    
    def _apply_baseline_update(self, update: LearningUpdate) -> bool:
        """Apply role baseline update."""
        baseline_updates = update.changes.get("baseline_updates", {})
        
        for role, baseline in baseline_updates.items():
            if role in self.role_baselines:
                self.role_baselines[role].update(baseline)
        
        logger.debug(f"Applied baseline updates: {baseline_updates}")
        return True
    
    def _apply_rule_creation(self, update: LearningUpdate) -> bool:
        """Apply new rule creation (placeholder for future enhancement)."""
        # This would integrate with audit engine policy rules
        logger.debug(f"Applied rule creation: {update.changes}")
        return True
    
    def get_current_weights(self) -> FactorWeights:
        """Get current factor weights."""
        return self.factor_weights
    
    def get_current_thresholds(self) -> Dict[str, float]:
        """Get current risk thresholds."""
        return self.risk_thresholds.copy()
    
    def get_learning_statistics(self) -> Dict[str, Any]:
        """Get learning system statistics."""
        total_updates = len(self.learning_updates)
        applied_updates = len([u for u in self.learning_updates if u.applied])
        pending_updates = len(self.pending_updates)
        
        # Update type distribution
        update_types = {}
        for update in self.learning_updates:
            utype = update.update_type.value if hasattr(update.update_type, "value") else update.update_type
            update_types[utype] = update_types.get(utype, 0) + 1
        
        return {
            "current_version": self.current_version,
            "total_updates": total_updates,
            "applied_updates": applied_updates,
            "pending_updates": pending_updates,
            "update_type_distribution": update_types,
            "learning_rate": self.learning_rate,
            "factor_weights": self.factor_weights.weights,
            "risk_thresholds": self.risk_thresholds,
            "role_baselines": self.role_baselines
        }
    
    def reset_learning(self, version: int = 1):
        """Reset learning to specified version."""
        self.current_version = version
        self.factor_weights = FactorWeights(
            weights={
                "K": 0.25, "U": 0.20, "I": 0.20,
                "R": 0.15, "P": 0.10, "T": 0.10
            },
            version=version,
            timestamp=time.time()
        )
        self.pending_updates.clear()
        
        # Keep learning history but mark as reset
        reset_update = LearningUpdate(
            update_id=f"RESET_{int(time.time())}",
            update_type=UpdateType.WEIGHT_ADJUSTMENT,
            timestamp=time.time(),
            version=version,
            description="Manual reset to default weights",
            changes={"reset": True, "previous_version": self.current_version},
            confidence=1.0
        )
        
        self.learning_updates.append(reset_update)
        self._save_learning_config()
        
        logger.info(f"Reset learning to version {version}")
    
    def export_learning_model(self, output_path: str) -> bool:
        """Export current learning model for analysis."""
        try:
            model_data = {
                "export_timestamp": time.time(),
                "version": self.current_version,
                "factor_weights": self.factor_weights.weights,
                "risk_thresholds": self.risk_thresholds,
                "role_baselines": self.role_baselines,
                "learning_parameters": {
                    "learning_rate": self.learning_rate,
                    "confidence_threshold": self.confidence_threshold
                },
                "statistics": self.get_learning_statistics()
            }
            
            with open(output_path, 'w') as f:
                json.dump(model_data, f, indent=2)
            
            logger.info(f"Exported learning model to {output_path}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to export learning model: {e}")
            return False
