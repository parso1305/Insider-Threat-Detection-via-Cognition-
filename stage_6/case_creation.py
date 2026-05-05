"""
Case Creation Module for Stage-6

Generates suspicious case objects for users with elevated risk scores.
"""

import time
import uuid
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
from datetime import datetime, timedelta
import logging
import threading

from .risk_consolidation import UnifiedRiskScore, RiskBand

logger = logging.getLogger(__name__)

@dataclass
class TimelineEvent:
    """Single event in user's suspicious timeline."""
    timestamp: float
    event_type: str
    severity: str
    description: str
    reason: str
    factors: Dict[str, float]

@dataclass
class CaseObject:
    """Suspicious case object for audit review."""
    case_id: str
    user_id: str
    risk_score: float
    risk_band: RiskBand
    top_contributing_factors: List[str]
    summarized_timeline: List[TimelineEvent]
    confidence_score: float
    created_timestamp: float
    metadata: Dict[str, Any]

class CaseCreator:
    """
    Creates suspicious case objects from unified risk scores.
    
    Generates comprehensive case files for users with elevated risk,
    including timeline summaries and factor explainability.
    """
    
    def __init__(self, min_risk_band: RiskBand = RiskBand.SUSPICIOUS):
        """
        Initialize case creator.
        
        Args:
            min_risk_band: Minimum risk band to create case (default: SUSPICIOUS)
        """
        self.min_risk_band = min_risk_band
        self.case_history = {}  # user_id -> list of cases
        self.last_case_time = {} # user_id -> float
        self.last_case_score = {} # user_id -> float
        self.lock = threading.Lock()
        
        logger.info(f"Initialized case creator with minimum risk band: {min_risk_band.value}")
    
    def should_create_case(self, risk_score: UnifiedRiskScore) -> bool:
        """
        Determine if a case should be created for the user.
        
        Args:
            risk_score: Unified risk score
            
        Returns:
            True if case should be created
        """
        if risk_score.band not in [RiskBand.SUSPICIOUS, RiskBand.CRITICAL]:
            return False
            
        user_id = risk_score.user_id
        current_time = time.time()
        
        with self.lock:
            last_time = self.last_case_time.get(user_id, 0)
            last_score = self.last_case_score.get(user_id, 0)
            
            # Cooldown check: 5 minutes (300 seconds)
            if current_time - last_time < 300:
                # Bypass cooldown if score jumped significantly (e.g., +10 points)
                if risk_score.score - last_score >= 10.0:
                    return True
                return False
                
        return True
    
    def create_case(self, risk_score: UnifiedRiskScore, 
                   factor_data: Dict[str, Any],
                   recent_events: List[Dict[str, Any]] = None) -> Optional[CaseObject]:
        """
        Create a suspicious case object.
        
        Args:
            risk_score: Unified risk score
            factor_data: Detailed factor breakdown
            recent_events: Recent suspicious events for timeline
            
        Returns:
            Case object or None if below threshold
        """
        if not self.should_create_case(risk_score):
            return None
        
        # Generate unique case ID
        case_id = f"CASE_{risk_score.user_id}_{int(time.time())}_{uuid.uuid4().hex[:8]}"
        
        # Create summarized timeline
        timeline = self._create_timeline_summary(recent_events or [], factor_data)
        
        # Extract top contributing factors
        top_factors = risk_score.top_factors[:5]  # Top 5 factors
        
        # Create case metadata
        metadata = {
            "risk_factors": risk_score.factor_contributions,
            "context": factor_data.get("context", {}),
            "temporal_analysis": factor_data.get("temporal_analysis", {}),
            "case_priority": self._determine_priority(risk_score),
            "escalation_history": self._get_escalation_history(risk_score.user_id)
        }
        
        case = CaseObject(
            case_id=case_id,
            user_id=risk_score.user_id,
            risk_score=risk_score.score,
            risk_band=risk_score.band,
            top_contributing_factors=top_factors,
            summarized_timeline=timeline,
            confidence_score=risk_score.confidence,
            created_timestamp=time.time(),
            metadata=metadata
        )
        
        # Store in history
        with self.lock:
            if risk_score.user_id not in self.case_history:
                self.case_history[risk_score.user_id] = []
            self.case_history[risk_score.user_id].append(case)
            self.last_case_time[risk_score.user_id] = time.time()
            self.last_case_score[risk_score.user_id] = risk_score.score
        
        logger.info(f"Created case {case_id} for user {risk_score.user_id} "
                   f"(risk: {risk_score.score}, band: {risk_score.band.value})")
        
        return case
    
    def _create_timeline_summary(self, events: List[Dict[str, Any]], 
                             factor_data: Dict[str, Any]) -> List[TimelineEvent]:
        """
        Create summarized timeline from recent events.
        
        Args:
            events: Recent suspicious events
            factor_data: Factor breakdown for context
            
        Returns:
            Summarized timeline events
        """
        timeline = []
        
        # Process recent events (limit to last 10 for clarity)
        recent_events = sorted(events, key=lambda x: x.get("timestamp", 0), reverse=True)[:10]
        
        for event in recent_events:
            prev_phase = event.get("previous_phase", "unknown")
            current_phase = event.get("phase", "unknown")
            minutes = event.get("persistence_minutes", 0)
            trajectory = event.get("trajectory", "unknown")
            reason = f"Phase {prev_phase} → {current_phase}, persistence {minutes} min, trajectory {trajectory}"
            
            timeline_event = TimelineEvent(
                timestamp=event.get("timestamp", time.time()),
                event_type=event.get("type", "behavioral_anomaly"),
                severity=self._determine_event_severity(event),
                description=self._create_event_description(event, factor_data),
                reason=reason,
                factors={
                    "K": event.get("knowledge_factor", 0.0),
                    "U": event.get("urgency_factor", 0.0),
                    "I": event.get("intent_factor", 0.0),
                    "R": event.get("risk_factor", 0.0),
                    "P": event.get("persistence_factor", 0.0),
                    "T": event.get("temporal_factor", 0.0)
                }
            )
            timeline.append(timeline_event)
        
        # If no recent events, create summary from current factors
        if not timeline:
            timeline.append(TimelineEvent(
                timestamp=time.time(),
                event_type="risk_elevation",
                severity="high" if factor_data.get("context", {}).get("persistence_24h", 0) > 0.7 else "medium",
                description=f"Elevated risk score detected: {factor_data.get('context', {}).get('role', 'unknown')} user showing concerning behavioral patterns",
                reason="Risk elevation triggered without specific recent event context.",
                factors=factor_data.get("factors", {})
            ))
        
        return timeline
    
    def _determine_event_severity(self, event: Dict[str, Any]) -> str:
        """Determine event severity based on factors."""
        risk_factor = event.get("risk_factor", 0.0)
        intent_factor = event.get("intent_factor", 0.0)
        
        if risk_factor > 0.8 or intent_factor > 0.8:
            return "critical"
        elif risk_factor > 0.6 or intent_factor > 0.6:
            return "high"
        elif risk_factor > 0.4 or intent_factor > 0.4:
            return "medium"
        else:
            return "low"
    
    def _create_event_description(self, event: Dict[str, Any], 
                                factor_data: Dict[str, Any]) -> str:
        """Create human-readable event description."""
        event_type = event.get("type", "behavioral_anomaly")
        phase = event.get("phase", "unknown")
        
        if event_type == "phase_escalation":
            return f"Behavioral phase escalation detected: {phase}"
        elif event_type == "trajectory_change":
            trajectory = event.get("trajectory", "unknown")
            return f"Trajectory pattern changed: {trajectory}"
        elif event_type == "volatility_spike":
            return "Increased behavioral volatility detected"
        else:
            return f"Behavioral anomaly detected in {event_type}"
    
    def _determine_priority(self, risk_score: UnifiedRiskScore) -> str:
        """Determine case priority based on risk score and band."""
        if risk_score.band == RiskBand.CRITICAL:
            return "CRITICAL"
        elif risk_score.band == RiskBand.SUSPICIOUS:
            return "HIGH"
        elif risk_score.band == RiskBand.WATCHLIST:
            return "MEDIUM"
        else:
            return "LOW"
    
    def _get_escalation_history(self, user_id: str) -> List[Dict[str, Any]]:
        """Get escalation history for user."""
        with self.lock:
            user_cases = list(self.case_history.get(user_id, []))
        
        history = []
        for case in user_cases[-5:]:  # Last 5 cases
            history.append({
                "case_id": case.case_id,
                "risk_score": case.risk_score,
                "risk_band": case.risk_band.value,
                "created_timestamp": case.created_timestamp
            })
        
        return history
    
    def get_case_statistics(self) -> Dict[str, Any]:
        """Get case creation statistics."""
        with self.lock:
            total_cases = sum(len(cases) for cases in self.case_history.values())
            
            band_counts = {}
            for user_cases in self.case_history.values():
                for case in user_cases:
                    band = case.risk_band.value
                    band_counts[band] = band_counts.get(band, 0) + 1
        
        return {
            "total_cases": total_cases,
            "users_with_cases": len(self.case_history),
            "cases_by_band": band_counts,
            "average_risk_score": self._calculate_average_risk_score()
        }
    
    def _calculate_average_risk_score(self) -> float:
        """Calculate average risk score across all cases."""
        all_scores = []
        with self.lock:
            for user_cases in self.case_history.values():
                for case in user_cases:
                    all_scores.append(case.risk_score)
        
        if not all_scores:
            return 0.0
        
        return sum(all_scores) / len(all_scores)
    
    def cleanup_old_cases(self, days_to_keep: int = 30):
        """Clean up old cases to manage memory."""
        cutoff_time = time.time() - (days_to_keep * 24 * 3600)
        
        cleaned_count = 0
        with self.lock:
            for user_id in list(self.case_history.keys()):
                user_cases = self.case_history[user_id]
                
                # Filter recent cases
                recent_cases = [case for case in user_cases 
                              if case.created_timestamp > cutoff_time]
                
                cleaned_count += len(user_cases) - len(recent_cases)
                self.case_history[user_id] = recent_cases
                
                # Remove users with no recent cases
                if not recent_cases:
                    del self.case_history[user_id]
        
        if cleaned_count > 0:
            logger.info(f"Cleaned up {cleaned_count} old cases (older than {days_to_keep} days)")
    
    def get_user_cases(self, user_id: str) -> List[CaseObject]:
        """Get all cases for a specific user."""
        with self.lock:
            return list(self.case_history.get(user_id, []))
    
    def get_recent_cases(self, hours: int = 24) -> List[CaseObject]:
        """Get all recent cases within specified hours."""
        cutoff_time = time.time() - (hours * 3600)
        
        recent_cases = []
        with self.lock:
            for user_cases in self.case_history.values():
                for case in user_cases:
                    if case.created_timestamp > cutoff_time:
                        recent_cases.append(case)
        
        return sorted(recent_cases, key=lambda x: x.created_timestamp, reverse=True)
