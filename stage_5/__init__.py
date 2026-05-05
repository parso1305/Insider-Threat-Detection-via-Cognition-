"""
Stage-5 Trajectory & Pattern Engine

This package implements behavioral pattern detection and trajectory analysis
for the cognitive security pipeline.

Components:
- short_window: Sliding window pattern detection
- trajectory: Pattern analysis and feature extraction
- intent_memory: Long-term intent storage with decay
- consumer: Kafka consumer for behavioral_phase events
- producer: Kafka producer for trajectory_signal events
"""

from .short_window import ShortTermWindow
from .trajectory import TrajectoryAnalyzer
from .intent_memory import IntentMemory
from .consumer import Stage5Consumer, ConsumerConfig
from .producer import Stage5Producer, ProducerConfig

__all__ = [
    'ShortTermWindow',
    'TrajectoryAnalyzer', 
    'IntentMemory',
    'Stage5Consumer',
    'ConsumerConfig',
    'Stage5Producer',
    'ProducerConfig'
]
