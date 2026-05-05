"""
Stage-7 Audit, Verdict & Feedback Loop

This package implements the final audit stage with decision handling,
verdict processing, and adaptive feedback learning.

Components:
- audit_engine: Audit decision handling (human, policy-based, hybrid)
- verdict_processor: Final audit verdict creation and output
- feedback_learning: Adaptive tuning based on audit verdicts
- consumer: Kafka consumer for audit_case_topic
- producer: Kafka producer for audit_verdict_topic
"""

from .audit_engine import AuditEngine, DecisionSource, VerdictType
from .verdict_processor import VerdictProcessor, AuditVerdict
from .feedback_learning import FeedbackLearner, LearningUpdate
from .consumer import Stage7Consumer, ConsumerConfig
from .producer import Stage7Producer, ProducerConfig

__all__ = [
    'AuditEngine',
    'DecisionSource',
    'VerdictType',
    'VerdictProcessor',
    'AuditVerdict',
    'FeedbackLearner',
    'LearningUpdate',
    'Stage7Consumer',
    'ConsumerConfig',
    'Stage7Producer',
    'ProducerConfig'
]
