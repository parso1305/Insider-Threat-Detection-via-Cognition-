"""
Risk Consolidation Module for Stage-6

Implements unified risk scoring with weighted factors and temporal escalation.
"""

import time
import math
from typing import Dict, Any, Optional, Tuple
from dataclasses import dataclass
from enum import Enum
import logging
import os
from collections import defaultdict

logger = logging.getLogger(__name__)

class RiskBand(Enum):
    """Risk classification bands."""
    NORMAL = "NORMAL"
    WATCHLIST = "WATCHLIST"
    SUSPICIOUS = "SUSPICIOUS"
    CRITICAL = "CRITICAL"

@dataclass
class RiskWeights:
    """Configurable weights for risk factors."""
    wk: float = 0.25  # Knowledge factor weight
    wu: float = 0.20  # Urgency factor weight
    wi: float = 0.20  # Intent factor weight
    wr: float = 0.15  # Risk factor weight
    wp: float = 0.10  # Persistence factor weight
    wt: float = 0.10  # Temporal factor weight
    
    def validate(self) -> bool:
        """Validate weights sum to 1.0."""
        total = self.wk + self.wu + self.wi + self.wr + self.wp + self.wt
        return abs(total - 1.0) < 0.001

@dataclass
class RiskThresholds:
    """Configurable risk thresholds for banding."""
    watchlist_min: float = 30.0
    suspicious_min: float = 60.0
    critical_min: float = 80.0
    
    def classify(self, score: float) -> RiskBand:
        """Classify risk score into band."""
        if score >= self.critical_min:
            return RiskBand.CRITICAL
        elif score >= self.suspicious_min:
            return RiskBand.SUSPICIOUS
        elif score >= self.watchlist_min:
            return RiskBand.WATCHLIST
        else:
            return RiskBand.NORMAL

@dataclass
class RiskFactors:
    """Container for risk factors from Stage-5."""
    user_id: str
    K: float  # Knowledge factor
    U: float  # Urgency factor
    I: float  # Intent factor
    R: float  # Risk factor
    P: float  # Persistence factor
    T: float  # Temporal escalation factor
    window_count: int
    persistence_12h: float
    persistence_24h: float
    role: str
    department: str
    timestamp: float
    phase: str
    phase_confidence: float
    trajectory: str
    
    @classmethod
    def from_stage5_output(cls, data: Dict[str, Any]) -> 'RiskFactors':
        """Create RiskFactors from Stage-5 output."""
        return cls(
            user_id=data.get("user", ""),
            
            # Map Stage-5 fields correctly
            K=0.0,
            U=0.0,
            I=data.get("intent_score", 0.0),
            R=0.0,
            P=min(1.0, data.get("persistence_minutes", 0) / 60.0),
            T=1.0 if data.get("trajectory") == "ESCALATING" else 0.0,
            
            window_count=1,
            persistence_12h=0.0,
            persistence_24h=0.0,
            
            role=data.get("role", "unknown"),
            department=data.get("department", "unknown"),
            
            timestamp=data.get("timestamp", time.time()),
            phase=data.get("current_phase", "BENIGN_BASELINE"),
            phase_confidence=data.get("intent_confidence", 1.0),
            trajectory=data.get("trajectory", "STABLE")
        )

@dataclass
class UnifiedRiskScore:
    """Unified risk score with explainability."""
    user_id: str
    score: float  # 0-100 bounded
    band: RiskBand
    factor_contributions: Dict[str, float]
    top_factors: list  # Top contributing factors
    confidence: float
    timestamp: float

class RiskConsolidator:
    """
    Risk consolidation engine with weighted scoring and temporal escalation.
    
    Combines multiple risk factors into a unified risk score while maintaining
    explainability and temporal escalation properties.
    """
    
    def __init__(self, weights: Optional[RiskWeights] = None, 
                 thresholds: Optional[RiskThresholds] = None):
        """
        Initialize risk consolidator.
        
        Args:
            weights: Risk factor weights (default from config)
            thresholds: Risk band thresholds (default from config)
        """
        self.weights = weights or self._load_weights()
        self.thresholds = thresholds or self._load_thresholds()
        self.user_history = {}  # User score history for temporal smoothing
        self.user_trend_history = defaultdict(list)  # Track last N raw scores for trend analysis
        
        # Validate weights
        if not self.weights.validate():
            logger.warning("Risk weights do not sum to 1.0, normalizing...")
            self._normalize_weights()
        
        logger.info(f"Initialized risk consolidator: weights={self.weights}, thresholds={self.thresholds}")
    
    def _load_weights(self) -> RiskWeights:
        """Load risk weights from environment or defaults."""
        return RiskWeights(
            wk=float(os.getenv("RISK_WEIGHT_K", "0.25")),
            wu=float(os.getenv("RISK_WEIGHT_U", "0.20")),
            wi=float(os.getenv("RISK_WEIGHT_I", "0.20")),
            wr=float(os.getenv("RISK_WEIGHT_R", "0.15")),
            wp=float(os.getenv("RISK_WEIGHT_P", "0.10")),
            wt=float(os.getenv("RISK_WEIGHT_T", "0.10"))
        )
    
    def _load_thresholds(self) -> RiskThresholds:
        """Load risk thresholds from environment or defaults."""
        return RiskThresholds(
            watchlist_min=float(os.getenv("RISK_THRESHOLD_WATCHLIST", "30.0")),
            suspicious_min=float(os.getenv("RISK_THRESHOLD_SUSPICIOUS", "60.0")),
            critical_min=float(os.getenv("RISK_THRESHOLD_CRITICAL", "80.0"))
        )
    
    def _normalize_weights(self):
        """Normalize weights to sum to 1.0."""
        total = self.weights.wk + self.weights.wu + self.weights.wi + self.weights.wr + self.weights.wp + self.weights.wt
        if total > 0:
            self.weights.wk /= total
            self.weights.wu /= total
            self.weights.wi /= total
            self.weights.wr /= total
            self.weights.wp /= total
            self.weights.wt /= total
    
    def calculate_unified_risk(self, factors: RiskFactors) -> UnifiedRiskScore:
        """
        Calculate unified risk score from factors.
        
        Args:
            factors: Risk factors from Stage-5
            
        Returns:
            Unified risk score with explainability
        """
        # Calculate weighted contributions
        contributions = {
            "Knowledge": self.weights.wk * factors.K,
            "Urgency": self.weights.wu * factors.U,
            "Intent": self.weights.wi * factors.I,
            "Risk": self.weights.wr * factors.R,
            "Persistence": self.weights.wp * factors.P,
            "Temporal": self.weights.wt * factors.T
        }
        
        # Calculate base score (0-100)
        base_score = sum(contributions.values()) * 100
        
        # Simple fallback logic if other factors are missing
        if base_score == 0 and factors.I > 0:
            base_score = factors.I * 100
            
        # Calculate phase score
        phase_weight = {
            "BENIGN_BASELINE": 0.1,
            "EXPLORATORY": 0.3,
            "RECON": 0.6,
            "PREPARATION": 0.8,
            "EXECUTION": 1.0
        }
        phase_score = phase_weight.get(factors.phase, 0.0) * factors.phase_confidence * 100
        phase_score *= factors.phase_confidence  # Quadratic penalty for low confidence
        phase_score = min(phase_score, 30.0)  # Cap phase score so it doesn't dominate
        
        # Calculate trajectory bonus
        trajectory_bonus = 0
        if factors.trajectory == "ESCALATING":
            trajectory_bonus += 10
        elif factors.trajectory == "FLUCTUATING":
            trajectory_bonus += 5

        # Apply temporal escalation (monotonic increase)
        temporal_bonus = self._calculate_temporal_escalation(factors)
        
        # Apply persistence dominance (short-term spikes are dampened)
        persistence_multiplier = self._calculate_persistence_multiplier(factors)
        
        # Role-based weighting
        role_multipliers = {"admin": 1.2, "developer": 1.1, "hr": 0.9}
        role_mult = role_multipliers.get(factors.role.lower(), 1.0)
        
        # Final score with bounds
        raw_final_score = (base_score + phase_score + trajectory_bonus)
        raw_final_score = raw_final_score * temporal_bonus * persistence_multiplier * role_mult
        
        # Trend Intelligence Logic
        user_id = factors.user_id
        trend_list = self.user_trend_history[user_id]
        trend_list.append(raw_final_score)
        if len(trend_list) > 10:
            trend_list.pop(0)
            
        # Detect escalation trend: If slope is consistently positive over last 5 events
        if len(trend_list) >= 5:
            recent_trend = trend_list[-5:]
            if all(recent_trend[i] < recent_trend[i+1] for i in range(4)):
                raw_final_score += 15.0  # Escalation bonus
                
        # Detect repeated high-risk
        critical_count = sum(1 for s in trend_list if s >= self.thresholds.critical_min)
        if critical_count >= 3:
            raw_final_score *= 1.2  # Repeated critical behavior penalty
            
        raw_final_score = min(100.0, max(0.0, raw_final_score))
        
        # Apply temporal smoothing
        if user_id not in self.user_history:
            self.user_history[user_id] = [raw_final_score, raw_final_score, raw_final_score]
            
        history = self.user_history[user_id]
        older_score = history[1]
        previous_score = history[2]
        
        smoothed_score = (raw_final_score * 0.6) + (previous_score * 0.3) + (older_score * 0.1)
        smoothed_score = min(100.0, max(0.0, smoothed_score))
        
        # Update history
        history[0] = older_score
        history[1] = previous_score
        history[2] = raw_final_score
        
        final_score = smoothed_score
        logger.info(f"Risk score computed: {final_score:.2f}")
        
        # Classify into risk band
        band = self.thresholds.classify(final_score)
        
        # Calculate confidence
        confidence = self._calculate_confidence(factors, final_score)
        
        # Identify top contributing factors
        top_factors = sorted(contributions.items(), key=lambda x: x[1], reverse=True)[:3]
        
        return UnifiedRiskScore(
            user_id=factors.user_id,
            score=round(final_score, 2),
            band=band,
            factor_contributions={k: round(v, 3) for k, v in contributions.items()},
            top_factors=[f"{k}: {round(v, 3)}" for k, v in top_factors],
            confidence=round(confidence, 3),
            timestamp=time.time()
        )
    
    def _calculate_temporal_escalation(self, factors: RiskFactors) -> float:
        """
        Calculate temporal escalation multiplier.
        
        Ensures risk increases monotonically with temporal patterns.
        """
        # Base temporal factor
        temporal_factor = factors.T
        
        # Escalation based on persistence duration
        if factors.persistence_24h > 0.8:  # High persistence
            return 1.2 + (temporal_factor * 0.3)
        elif factors.persistence_12h > 0.6:  # Medium persistence
            return 1.1 + (temporal_factor * 0.2)
        else:  # Low persistence
            return 1.0 + (temporal_factor * 0.1)
    
    def _calculate_persistence_multiplier(self, factors: RiskFactors) -> float:
        """
        Calculate persistence multiplier to dominate short-term spikes.
        
        High persistence amplifies risk, low persistence dampens it.
        """
        if factors.window_count < 3:
            # Very few observations - dampen significantly
            return 0.7
        elif factors.persistence_24h > 0.7:
            # High persistence - amplify
            return 1.1
        elif factors.persistence_12h > 0.5:
            # Medium persistence - slight amplification
            return 1.0
        else:
            # Low persistence - dampen short-term spikes
            return 0.8
    
    def _calculate_confidence(self, factors: RiskFactors, score: float) -> float:
        """
        Calculate confidence in risk score.
        
        Based on data quality and consistency.
        """
        # Base confidence from data volume
        data_confidence = min(1.0, factors.window_count / 10.0)
        
        # Consistency confidence from persistence
        consistency_confidence = factors.persistence_24h
        
        # Factor balance confidence
        factor_values = [factors.K, factors.U, factors.I, factors.R, factors.P, factors.T]
        max_factor = max(factor_values)
        min_factor = min(factor_values)
        balance_confidence = 1.0 - (max_factor - min_factor)
        
        # Weighted combination
        confidence = (data_confidence * 0.4 + 
                    consistency_confidence * 0.4 + 
                    balance_confidence * 0.2)
        
        return max(0.1, min(1.0, confidence))
    
    def get_factor_explainability(self, factors: RiskFactors) -> Dict[str, Any]:
        """
        Get detailed factor explainability.
        
        Returns:
            Dictionary with factor breakdown and reasoning
        """
        return {
            "factors": {
                "Knowledge": {"value": factors.K, "weight": self.weights.wk, "contribution": self.weights.wk * factors.K},
                "Urgency": {"value": factors.U, "weight": self.weights.wu, "contribution": self.weights.wu * factors.U},
                "Intent": {"value": factors.I, "weight": self.weights.wi, "contribution": self.weights.wi * factors.I},
                "Risk": {"value": factors.R, "weight": self.weights.wr, "contribution": self.weights.wr * factors.R},
                "Persistence": {"value": factors.P, "weight": self.weights.wp, "contribution": self.weights.wp * factors.P},
                "Temporal": {"value": factors.T, "weight": self.weights.wt, "contribution": self.weights.wt * factors.T}
            },
            "context": {
                "window_count": factors.window_count,
                "persistence_12h": factors.persistence_12h,
                "persistence_24h": factors.persistence_24h,
                "role": factors.role,
                "department": factors.department
            },
            "temporal_analysis": {
                "escalation_multiplier": self._calculate_temporal_escalation(factors),
                "persistence_multiplier": self._calculate_persistence_multiplier(factors)
            }
        }
