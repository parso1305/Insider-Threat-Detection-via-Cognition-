"""
Verdict Processor Module for Stage-7

Creates final audit verdict records - the terminal output of the pipeline.
"""

import time
import uuid
import json
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
from datetime import datetime
import logging
import os

from .audit_engine import AuditDecision, VerdictType, Classification, Severity

logger = logging.getLogger(__name__)

@dataclass
class AuditVerdict:
    """Canonical audit verdict record - final pipeline output."""
    audit_id: str
    case_id: str
    user_id: str
    verdict: VerdictType
    classification: Classification
    severity: Severity
    confidence: float
    evidence_summary: str
    decision_timestamp: float
    auditor_notes: str
    metadata: Dict[str, Any]

class VerdictProcessor:
    """
    Processes audit decisions into canonical verdict records.
    
    This is the FINAL stage of the pipeline - no further detection
    or scoring occurs after this point.
    """
    
    def __init__(self, storage_path: Optional[str] = None):
        """
        Initialize verdict processor.
        
        Args:
            storage_path: Optional path for persistent audit storage
        """
        BASE_DIR = os.path.dirname(os.path.abspath(__file__))
        default_path = os.path.join(BASE_DIR, "data", "audit_verdicts.json")
        self.storage_path = storage_path or os.getenv("AUDIT_STORAGE_PATH", default_path)
        self.verdict_history = []
        
        # Load existing verdicts
        self._load_verdict_history()
        
        logger.info(f"Initialized verdict processor with storage: {self.storage_path}")
    
    def create_verdict(self, audit_decision: AuditDecision, 
                     case_data: Dict[str, Any]) -> AuditVerdict:
        """
        Create canonical audit verdict from decision.
        
        Args:
            audit_decision: Audit decision from audit engine
            case_data: Original case data for context
            
        Returns:
            Canonical audit verdict record
        """
        # Generate unique audit ID
        audit_id = f"AUDIT_{int(time.time())}_{uuid.uuid4().hex[:8]}"
        
        # Enhance evidence summary with case context
        evidence_summary = self._enhance_evidence_summary(
            audit_decision.evidence_summary,
            case_data,
            audit_decision
        )
        
        # Create verdict record
        verdict = AuditVerdict(
            audit_id=audit_id,
            case_id=audit_decision.case_id,
            user_id=case_data.get("user_id", ""),
            verdict=audit_decision.verdict,
            classification=audit_decision.classification,
            severity=audit_decision.severity,
            confidence=audit_decision.confidence,
            evidence_summary=evidence_summary,
            decision_timestamp=audit_decision.decision_timestamp,
            auditor_notes=audit_decision.auditor_notes,
            metadata={
                "decision_source": audit_decision.decision_source.value,
                "original_case_risk": case_data.get("risk_score", 0.0),
                "original_case_band": case_data.get("risk_band", "UNKNOWN"),
                "top_factors": case_data.get("top_contributing_factors", []),
                "timeline_events": len(case_data.get("summarized_timeline", [])),
                "case_metadata": case_data.get("metadata", {}),
                "audit_metadata": audit_decision.metadata
            }
        )
        
        # Store in history
        self.verdict_history.append({
            "audit_id": verdict.audit_id,
            "case_id": verdict.case_id,
            "user_id": verdict.user_id,
            "verdict": verdict.verdict.value,
            "classification": verdict.classification.value,
            "severity": verdict.severity.value,
            "confidence": verdict.confidence,
            "evidence_summary": verdict.evidence_summary,
            "decision_timestamp": verdict.decision_timestamp,
            "auditor_notes": verdict.auditor_notes,
            "metadata": verdict.metadata
        })
        
        # Persist immediately (audit records are immutable)
        print("CALLING SAVE VERDICT FUNCTION")
        self._persist_verdict(verdict)
        
        logger.info(f"Created audit verdict {audit_id} for case {audit_decision.case_id}: "
                   f"{audit_decision.verdict.value} ({audit_decision.classification.value})")
        
        return verdict
    
    def _enhance_evidence_summary(self, base_summary: str, 
                                case_data: Dict[str, Any],
                                audit_decision: AuditDecision) -> str:
        """Enhance evidence summary with additional context."""
        enhanced = base_summary
        
        # Add risk context
        risk_score = case_data.get("risk_score", 0.0)
        enhanced += f" | Risk Score: {risk_score:.1f}"
        
        # Add factor context
        top_factors = case_data.get("top_contributing_factors", [])
        if top_factors:
            enhanced += f" | Top Factors: {', '.join(top_factors[:3])}"
        
        # Add timeline context
        timeline = case_data.get("summarized_timeline", [])
        if timeline:
            enhanced += f" | Timeline Events: {len(timeline)}"
            
            # Add most recent event type
            recent_events = sorted(timeline, key=lambda x: x.get("timestamp", 0), reverse=True)[:3]
            event_types = [event.get("event_type", "unknown") for event in recent_events]
            if event_types:
                enhanced += f" | Recent Events: {', '.join(event_types)}"
        
        # Add decision source context
        enhanced += f" | Decision Source: {audit_decision.decision_source.value}"
        
        # Add verdict and classification
        enhanced += f" | Verdict: {audit_decision.verdict.value}"
        enhanced += f" | Classification: {audit_decision.classification.value}"
        
        return enhanced
    
    def _load_verdict_history(self):
        """Load existing verdict history from storage."""
        try:
            if os.path.exists(self.storage_path):
                with open(self.storage_path, 'r') as f:
                    content = f.read().strip()

                    if not content:
                        self.verdict_history = []
                        return

                    data = json.loads(content)

                    if isinstance(data, dict) and "verdicts" in data:
                        self.verdict_history = data["verdicts"]
                    else:
                        self.verdict_history = []

            else:
                self.verdict_history = []

        except Exception as e:
            logger.warning(f"Corrupted verdict file, resetting: {e}")
            self.verdict_history = []
    
    def _persist_verdict(self, verdict: AuditVerdict):
        """Persist single verdict to storage (append-only)."""
        try:
            # Ensure directory exists
            os.makedirs(os.path.dirname(self.storage_path), exist_ok=True)
            
            print("WRITING VERDICT TO:", self.storage_path)

            # Load existing data safely
            existing_data = {"verdicts": []}
            if os.path.exists(self.storage_path):
                try:
                    with open(self.storage_path, 'r') as f:
                        content = f.read().strip()
                        if content:  # only parse if not empty
                            existing_data = json.loads(content)
                            if not isinstance(existing_data, dict):
                                existing_data = {"verdicts": []}
                            elif "verdicts" not in existing_data:
                                existing_data["verdicts"] = []
                except Exception as e:
                    print("Corrupted JSON detected, resetting file:", e)
                    existing_data = {"verdicts": []}
            
            # Append new verdict (immutable append-only)
            new_verdict = {
                "audit_id": verdict.audit_id,
                "case_id": verdict.case_id,
                "user_id": verdict.user_id,
                "verdict": verdict.verdict.value,
                "classification": verdict.classification.value,
                "severity": verdict.severity.value,
                "confidence": verdict.confidence,
                "evidence_summary": verdict.evidence_summary,
                "decision_timestamp": verdict.decision_timestamp,
                "auditor_notes": verdict.auditor_notes,
                "metadata": verdict.metadata,
                "created_at": time.time(),
                "saved_at": time.time()
            }
            existing_data["verdicts"].append(new_verdict)
            print("TOTAL VERDICTS NOW:", len(existing_data["verdicts"]))
            
            # Write back (atomic operation)
            temp_file = self.storage_path + ".tmp"
            with open(temp_file, 'w') as f:
                json.dump(existing_data, f, indent=2, default=str)
            
            # Atomic rename
            import shutil
            shutil.move(temp_file, self.storage_path)
            
            print("VERDICT SAVED SUCCESSFULLY")
            logger.debug(f"Persisted audit verdict {verdict.audit_id}")
            
        except Exception as e:
            logger.error(f"Failed to write verdict JSON: {e}", exc_info=True)
            raise
    
    def get_verdict_statistics(self, days: int = 30) -> Dict[str, Any]:
        """Get verdict statistics for specified time period."""
        cutoff_time = time.time() - (days * 24 * 3600)
        
        recent_verdicts = [
            v for v in self.verdict_history 
            if v["decision_timestamp"] > cutoff_time
        ]
        
        if not recent_verdicts:
            return {"period_days": days, "total_verdicts": 0}
        
        total = len(recent_verdicts)
        
        # Count verdict types
        verdict_counts = {}
        classification_counts = {}
        severity_counts = {}
        
        for verdict in recent_verdicts:
            # Verdict counts
            verdict_type = verdict["verdict"]
            verdict_counts[verdict_type] = verdict_counts.get(verdict_type, 0) + 1
            
            # Classification counts
            classification = verdict["classification"]
            classification_counts[classification] = classification_counts.get(classification, 0) + 1
            
            # Severity counts
            severity = verdict["severity"]
            severity_counts[severity] = severity_counts.get(severity, 0) + 1
        
        # Calculate averages
        avg_confidence = sum(v["confidence"] for v in recent_verdicts) / total
        
        # User statistics
        unique_users = len(set(v["user_id"] for v in recent_verdicts))
        
        return {
            "period_days": days,
            "total_verdicts": total,
            "unique_users": unique_users,
            "verdict_distribution": verdict_counts,
            "classification_distribution": classification_counts,
            "severity_distribution": severity_counts,
            "average_confidence": round(avg_confidence, 3),
            "verdicts_per_day": round(total / days, 2)
        }
    
    def get_user_verdict_history(self, user_id: str, days: int = 30) -> List[AuditVerdict]:
        """Get verdict history for specific user."""
        cutoff_time = time.time() - (days * 24 * 3600)
        
        user_verdicts = [
            v for v in self.verdict_history 
            if v["user_id"] == user_id and v["decision_timestamp"] > cutoff_time
        ]
        
        return sorted(user_verdicts, key=lambda x: x["decision_timestamp"], reverse=True)
    
    def get_verdict_by_id(self, audit_id: str) -> Optional[AuditVerdict]:
        """Get specific verdict by audit ID."""
        for verdict in self.verdict_history:
            if verdict["audit_id"] == audit_id:
                return verdict
        return None
    
    def export_verdicts(self, output_path: str, format_type: str = "json", 
                       days: int = 30) -> bool:
        """
        Export verdicts for external analysis.
        
        Args:
            output_path: Output file path
            format_type: Export format (json, csv)
            days: Time period to export
            
        Returns:
            True if export successful
        """
        try:
            cutoff_time = time.time() - (days * 24 * 3600)
            recent_verdicts = [
                v for v in self.verdict_history 
                if v["decision_timestamp"] > cutoff_time
            ]
            
            if format_type.lower() == "csv":
                return self._export_csv(recent_verdicts, output_path)
            else:
                return self._export_json(recent_verdicts, output_path)
                
        except Exception as e:
            logger.error(f"Failed to export verdicts: {e}")
            return False
    
    def _export_json(self, verdicts: List[AuditVerdict], output_path: str) -> bool:
        """Export verdicts as JSON."""
        export_data = {
            "export_timestamp": time.time(),
            "period_days": 30,
            "total_verdicts": len(verdicts),
            "verdicts": [
                {
                    "audit_id": v["audit_id"],
                    "case_id": v["case_id"],
                    "user_id": v["user_id"],
                    "verdict": v["verdict"],
                    "classification": v["classification"],
                    "severity": v["severity"],
                    "confidence": v["confidence"],
                    "evidence_summary": v["evidence_summary"],
                    "decision_timestamp": v["decision_timestamp"],
                    "auditor_notes": v["auditor_notes"],
                    "metadata": v["metadata"]
                }
                for v in verdicts
            ]
        }
        
        with open(output_path, 'w') as f:
            json.dump(export_data, f, indent=2, default=str)
        
        logger.info(f"Exported {len(verdicts)} verdicts to {output_path}")
        return True
    
    def _export_csv(self, verdicts: List[AuditVerdict], output_path: str) -> bool:
        """Export verdicts as CSV."""
        import csv
        
        with open(output_path, 'w', newline='') as f:
            writer = csv.writer(f)
            
            # Header
            writer.writerow([
                'audit_id', 'case_id', 'user_id', 'verdict', 'classification',
                'severity', 'confidence', 'decision_timestamp', 'auditor_notes'
            ])
            
            # Data rows
            for v in verdicts:
                writer.writerow([
                    v["audit_id"],
                    v["case_id"],
                    v["user_id"],
                    v["verdict"],
                    v["classification"],
                    v["severity"],
                    v["confidence"],
                    datetime.fromtimestamp(v["decision_timestamp"]).isoformat(),
                    v["auditor_notes"]
                ])
        
        logger.info(f"Exported {len(verdicts)} verdicts to CSV {output_path}")
        return True
    
    def cleanup_old_verdicts(self, days_to_keep: int = 365):
        """Clean up old verdicts to manage storage size."""
        cutoff_time = time.time() - (days_to_keep * 24 * 3600)
        
        original_count = len(self.verdict_history)
        self.verdict_history = [
            v for v in self.verdict_history 
            if v["decision_timestamp"] > cutoff_time
        ]
        
        cleaned_count = original_count - len(self.verdict_history)
        
        if cleaned_count > 0:
            # Rewrite storage file with cleaned data
            self._rewrite_storage()
            logger.info(f"Cleaned up {cleaned_count} old verdicts (older than {days_to_keep} days)")
    
    def _rewrite_storage(self):
        """Rewrite storage file with current verdict history."""
        try:
            storage_data = {
                "last_updated": time.time(),
                "total_verdicts": len(self.verdict_history),
                "verdicts": self.verdict_history
            }
            
            with open(self.storage_path, 'w') as f:
                json.dump(storage_data, f, indent=2, default=str)
                
        except Exception as e:
            logger.error(f"Failed to rewrite storage: {e}")
