"""
Stage-6 Risk Consolidation & Case Creation

This package implements risk consolidation from Stage-5 outputs and generates
suspicious cases for audit review.

Components:
- risk_consolidation: Unified risk scoring with weighted factors
- case_creation: Case object generation for suspicious users
- consumer: Kafka consumer for stage_5_suspicious_memory
- producer: Kafka producer for audit_case_topic
"""

from .risk_consolidation import RiskConsolidator, RiskBand
from .case_creation import CaseCreator, CaseObject
from .consumer import Stage6Consumer, ConsumerConfig
from .producer import Stage6Producer, ProducerConfig

__all__ = [
    'RiskConsolidator',
    'RiskBand',
    'CaseCreator', 
    'CaseObject',
    'Stage6Consumer',
    'ConsumerConfig',
    'Stage6Producer',
    'ProducerConfig'
]
