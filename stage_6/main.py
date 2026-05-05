"""
Stage-6 Risk Consolidation & Case Creation - Main Entry Point

Orchestrates risk consolidation and case creation pipeline.
"""

import sys
import os
import signal
import logging
import argparse
from typing import Dict, Any

# Add parent directory to path for imports when run directly
if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stage_6.consumer import Stage6Consumer, ConsumerConfig

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)

def create_consumer_config(args) -> ConsumerConfig:
    """Create consumer configuration from command line arguments."""
    return ConsumerConfig(
        bootstrap_servers=args.kafka_servers,
        input_topic=args.input_topic or os.getenv("STAGE_6_INPUT_TOPIC", "trajectory_signal"),
        output_topic=args.output_topic,
        consumer_group=args.consumer_group,
        poll_timeout_ms=args.poll_timeout,
        case_persistence_path=args.persistence_path,
        cleanup_interval_hours=args.cleanup_interval,
        max_cases_per_user=args.max_cases_per_user
    )

def run_risk_consolidation_mode(args):
    """Run Stage-6 risk consolidation mode."""
    logger.info("Starting Stage-6 Risk Consolidation & Case Creation")
    logger.info("Unified risk scoring and suspicious case generation")
    
    try:
        # Create configuration
        config = create_consumer_config(args)
        
        # Create and start consumer
        consumer = Stage6Consumer(config)
        
        # Set up signal handlers for graceful shutdown
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, shutting down...")
            consumer.stop()
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Start consuming
        consumer.start_consuming()
        
    except Exception as e:
        logger.error(f"Error in risk consolidation mode: {e}")
        raise

def main():
    """Main entry point for Stage-6."""
    parser = argparse.ArgumentParser(
        description='Stage-6 Risk Consolidation & Case Creation',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run risk consolidation with default settings
  python -m stage_6.main --mode risk_consolidation
  
  # Custom configuration
  python -m stage_6.main --mode risk_consolidation \\
    --kafka-servers localhost:9092 \\
    --input-topic stage_5_suspicious_memory \\
    --output-topic audit_case_topic
        """
    )
    
    # Operation mode
    parser.add_argument(
        '--mode',
        choices=['risk_consolidation'],
        default='risk_consolidation',
        help='Operation mode (default: risk_consolidation)'
    )
    
    # Kafka configuration
    parser.add_argument(
        '--kafka-servers',
        default='127.0.0.1:9092',
        help='Kafka bootstrap servers (default: 127.0.0.1:9092)'
    )
    
    parser.add_argument(
        '--input-topic',
        default=None,
        help='Input Kafka topic (default: None, falls back to trajectory_signal)'
    )
    
    parser.add_argument(
        '--output-topic',
        default='audit_case_topic',
        help='Output Kafka topic (default: audit_case_topic)'
    )
    
    parser.add_argument(
        '--consumer-group',
        default='stage-6-risk-consolidation',
        help='Kafka consumer group (default: stage-6-risk-consolidation)'
    )
    
    # Processing configuration
    parser.add_argument(
        '--poll-timeout',
        type=int,
        default=1000,
        help='Kafka poll timeout in milliseconds (default: 1000)'
    )
    
    parser.add_argument(
        '--persistence-path',
        default='data/audit_cases.json',
        help='Path for case persistence (default: data/audit_cases.json)'
    )
    
    parser.add_argument(
        '--cleanup-interval',
        type=int,
        default=24,
        help='Cleanup interval in hours (default: 24)'
    )
    
    parser.add_argument(
        '--max-cases-per-user',
        type=int,
        default=100,
        help='Maximum cases to store per user (default: 100)'
    )
    
    # Logging configuration
    parser.add_argument(
        '--log-level',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        default='INFO',
        help='Logging level (default: INFO)'
    )
    
    parser.add_argument(
        '--quiet',
        action='store_true',
        help='Reduce logging output'
    )
    
    args = parser.parse_args()
    
    # Configure logging level
    if not args.quiet:
        if args.log_level == 'DEBUG':
            logging.getLogger().setLevel(logging.DEBUG)
        elif args.log_level == 'WARNING':
            logging.getLogger().setLevel(logging.WARNING)
        elif args.log_level == 'ERROR':
            logging.getLogger().setLevel(logging.ERROR)
        else:
            logging.getLogger().setLevel(logging.INFO)
    
    # Log configuration
    logger.info(f"Stage-6 Risk Consolidation starting with mode: {args.mode}")
    logger.info(f"Kafka servers: {args.kafka_servers}")
    logger.info(f"Input topic: {args.input_topic}")
    logger.info(f"Output topic: {args.output_topic}")
    logger.info(f"Consumer group: {args.consumer_group}")
    logger.info(f"Persistence path: {args.persistence_path}")
    
    try:
        if args.mode == 'risk_consolidation':
            run_risk_consolidation_mode(args)
        else:
            logger.error(f"Unknown mode: {args.mode}")
            sys.exit(1)
            
    except KeyboardInterrupt:
        logger.info("Stage-6 risk consolidation stopped by user")
    except Exception as e:
        logger.error(f"Stage-6 risk consolidation failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
