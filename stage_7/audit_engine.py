"""
Audit Engine Module for Stage-7

Handles audit decisions from multiple sources: human, policy-based, and hybrid.
"""

import time
import uuid
from typing import Dict, Any, Optional, List, Callable
from dataclasses import dataclass
from enum import Enum
import logging
import os

logger = logging.getLogger(__name__)

class DecisionSource(Enum):
    """Audit decision sources."""
    HUMAN = "human"
    POLICY_BASED = "policy_based"
    HYBRID = "hybrid"

class VerdictType(Enum):
    """Audit verdict types."""
    CONFIRMED = "CONFIRMED"
    FALSE_POSITIVE = "FALSE_POSITIVE"
    INCONCLUSIVE = "INCONCLUSIVE"

class Classification(Enum):
    """Threat classification types."""
    INSIDER_THREAT = "insider_threat"
    MISUSE = "misuse"
    DATA_EXFILTRATION = "data_exfiltration"
    SABOTAGE = "sabotage"
    FRAUD = "fraud"
    POLICY_VIOLATION = "policy_violation"
    UNKNOWN = "unknown"

class Severity(Enum):
    """Audit severity levels."""
    CRITICAL = "CRITICAL"
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"
    INFO = "INFO"

@dataclass
class AuditDecision:
    """Audit decision input."""
    case_id: str
    decision_source: DecisionSource
    verdict: VerdictType
    classification: Classification
    severity: Severity
    confidence: float
    evidence_summary: str
    auditor_notes: str
    decision_timestamp: float
    metadata: Dict[str, Any]

@dataclass
class PolicyRule:
    """Policy-based audit rule."""
    rule_id: str
    name: str
    description: str
    conditions: Dict[str, Any]
    verdict: VerdictType
    classification: Classification
    severity: Severity
    confidence_threshold: float
    weight: float = 1.0
    priority: int = 0

class AuditEngine:
    """
    Audit decision engine supporting multiple decision sources.
    
    Handles human decisions, automated policy-based decisions,
    and hybrid combinations with configurable weighting.
    """
    
    def __init__(self, decision_source: DecisionSource = DecisionSource.HYBRID,
                 policy_rules: Optional[List[PolicyRule]] = None):
        """
        Initialize audit engine.
        
        Args:
            decision_source: Primary decision source
            policy_rules: List of policy rules for automated decisions
        """
        self.decision_source = decision_source
        self.policy_rules = policy_rules or self._load_default_rules()
        
        # Decision history for learning
        self.decision_history = []
        
        # Hybrid decision weights
        self.hybrid_weights = {
            "human": float(os.getenv("AUDIT_HUMAN_WEIGHT", "0.6")),
            "policy": float(os.getenv("AUDIT_POLICY_WEIGHT", "0.4"))
        }
        
        logger.info(f"Initialized audit engine with decision source: {decision_source.value}")
        logger.info(f"Loaded {len(self.policy_rules)} policy rules")
    
    def _load_default_rules(self) -> List[PolicyRule]:
        """Load default policy rules for automated decisions."""
        return [
            PolicyRule(
                rule_id="RULE_TEMPORAL_ESCALATION",
                name="Temporal Escalation",
                description="Repeated suspicious activities over time",
                conditions={
                    "min_risk_score": 50.0,
                    "temporal_escalation": True
                },
                verdict=VerdictType.CONFIRMED,
                classification=Classification.INSIDER_THREAT,
                severity=Severity.CRITICAL,
                confidence_threshold=0.2,
                weight=2.5,
                priority=15
            ),
            PolicyRule(
                rule_id="RULE_INTENT_OVERRIDE",
                name="High Intent Override",
                description="High intent behavior indicates insider threat",
                conditions={
                    "intent_threshold": 0.5
                },
                verdict=VerdictType.CONFIRMED,
                classification=Classification.INSIDER_THREAT,
                severity=Severity.CRITICAL,
                confidence_threshold=0.1,
                weight=2.0,
                priority=10
            ),
            PolicyRule(
                rule_id="RULE_INSIDER_HIGH",
                name="High Risk Insider Threat",
                description="Elevated behavioral anomaly with high risk score",
                conditions={
                    "min_risk_score": 60.0
                },
                verdict=VerdictType.CONFIRMED,
                classification=Classification.INSIDER_THREAT,
                severity=Severity.HIGH,
                confidence_threshold=0.1,
                weight=1.5,
                priority=8
            ),
            PolicyRule(
                rule_id="RULE_SUSPICIOUS",
                name="Suspicious Activity",
                description="Moderate anomaly risk",
                conditions={
                    "min_risk_score": 40.0
                },
                verdict=VerdictType.CONFIRMED,
                classification=Classification.MISUSE,
                severity=Severity.MEDIUM,
                confidence_threshold=0.1,
                weight=1.0,
                priority=5
            ),
            PolicyRule(
                rule_id="RULE_LOW",
                name="Low Risk / Benign",
                description="Low anomaly risk",
                conditions={
                    "max_risk_score": 40.0
                },
                verdict=VerdictType.FALSE_POSITIVE,
                classification=Classification.UNKNOWN,
                severity=Severity.LOW,
                confidence_threshold=0.05,
                weight=0.5,
                priority=1
            )
        ]
    
    def evaluate_case(self, case_data: Dict[str, Any], 
                    human_decision: Optional[AuditDecision] = None) -> AuditDecision:
        """
        Evaluate audit case and return decision.
        
        Args:
            case_data: Case data from Stage-6
            human_decision: Optional human decision for hybrid mode
            
        Returns:
            Audit decision with verdict and classification
        """
        if self.decision_source == DecisionSource.HUMAN:
            if not human_decision:
                raise ValueError("Human decision required for human decision source")
            return human_decision
        
        elif self.decision_source == DecisionSource.POLICY_BASED:
            return self._evaluate_policy_rules(case_data)
        
        elif self.decision_source == DecisionSource.HYBRID:
            return self._evaluate_hybrid_decision(case_data, human_decision)
        
        else:
            raise ValueError(f"Unknown decision source: {self.decision_source}")
    
    def _evaluate_policy_rules(self, case_data: Dict[str, Any]) -> AuditDecision:
        """Evaluate case against policy rules."""
        risk_score = case_data.get("risk_score", 0.0)
        confidence = case_data.get("confidence_score", 0.0)
        metadata = case_data.get("metadata", {})
        
        best_match = None
        best_score = 0.0
        
        for rule in self.policy_rules:
            if self._rule_matches(rule, case_data):
                # Calculate match score based on rule conditions
                match_score = self._calculate_rule_match_score(rule, case_data)
                weighted_score = match_score * rule.weight
                
                # Use priority to break ties, or override lower priority rules if score is decent
                is_better = False
                if not best_match:
                    is_better = True
                elif rule.priority > best_match.priority:
                    is_better = True
                elif rule.priority == best_match.priority and weighted_score > best_score:
                    is_better = True

                if is_better:
                    best_score = weighted_score
                    best_match = rule
        
        if best_match:
            return AuditDecision(
                case_id=case_data.get("case_id", ""),
                decision_source=DecisionSource.POLICY_BASED,
                verdict=best_match.verdict,
                classification=best_match.classification,
                severity=best_match.severity,
                confidence=min(1.0, best_score),
                evidence_summary=self._create_evidence_summary(case_data, best_match),
                auditor_notes=f"Automated decision based on rule: {best_match.name}",
                decision_timestamp=time.time(),
                metadata={
                    "rule_id": best_match.rule_id,
                    "rule_match_score": best_score,
                    "case_data": case_data
                }
            )
        else:
            if risk_score >= 50:
                verdict = VerdictType.CONFIRMED
                classification = Classification.INSIDER_THREAT
            else:
                verdict = VerdictType.FALSE_POSITIVE
                classification = Classification.UNKNOWN

            return AuditDecision(
                case_id=case_data.get("case_id", ""),
                decision_source=DecisionSource.POLICY_BASED,
                verdict=verdict,
                classification=classification,
                severity=Severity.INFO,
                confidence=0.3,
                evidence_summary="No policy rules matched the case",
                auditor_notes="No matching policy rules found",
                decision_timestamp=time.time(),
                metadata={"case_data": case_data}
            )
    
    def _evaluate_hybrid_decision(self, case_data: Dict[str, Any], 
                                human_decision: Optional[AuditDecision]) -> AuditDecision:
        """Evaluate hybrid decision combining human and policy inputs."""
        if not human_decision:
            # Fall back to policy-based decision
            logger.warning(f"No human decision provided for case {case_data.get('case_id')}, using policy-based decision")
            return self._evaluate_policy_rules(case_data)
        
        # Get policy-based decision
        policy_decision = self._evaluate_policy_rules(case_data)
        
        # Combine decisions using weighted approach
        human_weight = self.hybrid_weights["human"]
        policy_weight = self.hybrid_weights["policy"]
        
        # Combine confidences
        combined_confidence = (human_decision.confidence * human_weight + 
                            policy_decision.confidence * policy_weight)
        
        # Choose verdict based on higher confidence weighted by source
        human_score = human_decision.confidence * human_weight
        policy_score = policy_decision.confidence * policy_weight
        
        if human_score >= policy_score:
            final_verdict = human_decision.verdict
            final_classification = human_decision.classification
            final_severity = human_decision.severity
            final_notes = f"Hybrid decision (human-weighted): {human_decision.auditor_notes}"
        else:
            final_verdict = policy_decision.verdict
            final_classification = policy_decision.classification
            final_severity = policy_decision.severity
            final_notes = f"Hybrid decision (policy-weighted): {policy_decision.auditor_notes}"
        
        return AuditDecision(
            case_id=case_data.get("case_id", ""),
            decision_source=DecisionSource.HYBRID,
            verdict=final_verdict,
            classification=final_classification,
            severity=final_severity,
            confidence=combined_confidence,
            evidence_summary=self._create_hybrid_evidence_summary(case_data, human_decision, policy_decision),
            auditor_notes=final_notes,
            decision_timestamp=time.time(),
            metadata={
                "human_decision": {
                    "verdict": human_decision.verdict.value,
                    "confidence": human_decision.confidence,
                    "weight": human_weight
                },
                "policy_decision": {
                    "verdict": policy_decision.verdict.value,
                    "confidence": policy_decision.confidence,
                    "weight": policy_weight
                },
                "case_data": case_data
            }
        )
    
    def _rule_matches(self, rule: PolicyRule, case_data: Dict[str, Any]) -> bool:
        """Check if policy rule matches case data."""
        conditions = rule.conditions
        risk_score = case_data.get("risk_score", 0.0)
        metadata = case_data.get("metadata", {})
        
        # Check minimum risk score
        if "min_risk_score" in conditions:
            if risk_score < conditions["min_risk_score"]:
                return False
        
        # Check maximum risk score
        if "max_risk_score" in conditions:
            if risk_score > conditions["max_risk_score"]:
                return False
                
        # Check intent threshold (dual format support)
        intent = metadata.get("risk_factors", {}).get("Intent", 0.0)
        if intent == 0.0:
            intent = case_data.get("factors", {}).get("I", 0.0)

        if "intent_threshold" in conditions:
            if intent < conditions["intent_threshold"]:
                return False

        # Temporal escalation check
        if conditions.get("temporal_escalation"):
            trajectory = case_data.get("trajectory", "")
            temporal = metadata.get("risk_factors", {}).get("Temporal", 0.0)
            if temporal == 0.0:
                temporal = case_data.get("factors", {}).get("T", 0.0)
            if trajectory != "ESCALATING" and temporal < 0.3:
                return False
        
        return True
    
    def _calculate_rule_match_score(self, rule: PolicyRule, case_data: Dict[str, Any]) -> float:
        """Calculate how well the rule matches the case."""
        risk_score = case_data.get("risk_score", 0.0)
        confidence = case_data.get("confidence_score", 0.0)
        
        # Weighted formula matching Stage-6 data characteristics
        score = (risk_score / 100.0) * 0.7 + confidence * 0.3
        
        # Bonus for high risk scores matching critical rules
        if rule.severity == Severity.CRITICAL and risk_score > 80:
            score += 0.2
        elif rule.severity == Severity.HIGH and risk_score > 60:
            score += 0.1
        
        # Penalty for low confidence
        if confidence < rule.confidence_threshold:
            score -= 0.3
        
        return max(0.0, min(1.0, score))
    
    def _create_evidence_summary(self, case_data: Dict[str, Any], rule: PolicyRule) -> str:
        """Create evidence summary for policy-based decision."""
        risk_score = case_data.get("risk_score", 0.0)
        top_factors = case_data.get("top_contributing_factors", [])
        
        summary = f"Policy rule '{rule.name}' matched. "
        summary += f"Risk score: {risk_score:.1f}, "
        summary += f"Top factors: {', '.join(top_factors[:3])}"
        
        return summary
    
    def _create_hybrid_evidence_summary(self, case_data: Dict[str, Any], 
                                   human_decision: AuditDecision,
                                   policy_decision: AuditDecision) -> str:
        """Create evidence summary for hybrid decision."""
        risk_score = case_data.get("risk_score", 0.0)
        
        summary = f"Hybrid decision for risk score {risk_score:.1f}. "
        summary += f"Human: {human_decision.verdict.value} (conf: {human_decision.confidence:.2f}), "
        summary += f"Policy: {policy_decision.verdict.value} (conf: {policy_decision.confidence:.2f})"
        
        return summary
    
    def add_decision_to_history(self, decision: AuditDecision):
        """Add decision to history for learning."""
        self.decision_history.append(decision)
        
        # Keep history manageable
        if len(self.decision_history) > 10000:
            self.decision_history = self.decision_history[-5000:]
        
        logger.debug(f"Added decision to history: {decision.case_id} -> {decision.verdict.value}")
    
    def get_decision_statistics(self) -> Dict[str, Any]:
        """Get decision statistics."""
        if not self.decision_history:
            return {"total_decisions": 0}
        
        total = len(self.decision_history)
        verdict_counts = {}
        source_counts = {}
        classification_counts = {}
        
        for decision in self.decision_history:
            # Count verdicts
            verdict = decision.verdict.value
            verdict_counts[verdict] = verdict_counts.get(verdict, 0) + 1
            
            # Count sources
            source = decision.decision_source.value
            source_counts[source] = source_counts.get(source, 0) + 1
            
            # Count classifications
            classification = decision.classification.value
            classification_counts[classification] = classification_counts.get(classification, 0) + 1
        
        avg_confidence = sum(d.confidence for d in self.decision_history) / total
        
        return {
            "total_decisions": total,
            "verdict_distribution": verdict_counts,
            "source_distribution": source_counts,
            "classification_distribution": classification_counts,
            "average_confidence": round(avg_confidence, 3),
            "decision_source": self.decision_source.value
        }
    
    def update_policy_rules(self, new_rules: List[PolicyRule]):
        """Update policy rules (for learning)."""
        self.policy_rules.extend(new_rules)
        logger.info(f"Updated policy rules: added {len(new_rules)} new rules")
    
    def get_policy_rules(self) -> List[PolicyRule]:
        """Get current policy rules."""
        return self.policy_rules.copy()
