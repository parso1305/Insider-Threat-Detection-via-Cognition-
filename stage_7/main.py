"""
Stage-7 Audit, Verdict & Feedback Loop - Main Entry Point

Orchestrates audit processing, verdict creation, and adaptive learning.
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

from stage_7.consumer import Stage7Consumer, ConsumerConfig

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
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        consumer_group=args.consumer_group,
        decision_source=args.decision_source,
        poll_timeout_ms=args.poll_timeout,
        learning_config_path=args.learning_config_path,
        verdict_storage_path=args.verdict_storage_path,
        learning_batch_size=args.learning_batch_size,
        cleanup_interval_hours=args.cleanup_interval
    )

def run_audit_mode(args):
    """Run Stage-7 audit processing mode."""
    logger.info("Starting Stage-7 Audit, Verdict & Feedback Loop")
    logger.info("Final audit processing with adaptive learning")
    
    try:
        # Create configuration
        config = create_consumer_config(args)
        
        # Create and start consumer
        consumer = Stage7Consumer(config)
        
        # Set up signal handlers for graceful shutdown
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, shutting down...")
            consumer.stop()
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Start consuming
        consumer.start_consuming()
        
    except Exception as e:
        logger.error(f"Error in audit mode: {e}")
        raise

def main():
    """Main entry point for Stage-7."""
    parser = argparse.ArgumentParser(
        description='Stage-7 Audit, Verdict & Feedback Loop',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run audit processing with default settings
  python -m stage_7.main --mode audit
  
  # Custom configuration with human decisions
  python -m stage_7.main --mode audit \\
    --decision-source human \\
    --kafka-servers localhost:9092 \\
    --input-topic audit_case_topic \\
    --output-topic audit_verdict_topic
  
  # Export audit data
  python -m stage_7.main --mode audit --export /tmp/audit_export.json
        """
    )
    
    # Operation mode
    parser.add_argument(
        '--mode',
        choices=['audit'],
        default='audit',
        help='Operation mode (default: audit)'
    )
    
    # Kafka configuration
    parser.add_argument(
        '--kafka-servers',
        default='127.0.0.1:9092',
        help='Kafka bootstrap servers (default: 127.0.0.1:9092)'
    )
    
    parser.add_argument(
        '--input-topic',
        default='audit_case_topic',
        help='Input Kafka topic (default: audit_case_topic)'
    )
    
    parser.add_argument(
        '--output-topic',
        default='audit_verdict_topic',
        help='Output Kafka topic (default: audit_verdict_topic)'
    )
    
    parser.add_argument(
        '--consumer-group',
        default='stage-7-audit-processing',
        help='Kafka consumer group (default: stage-7-audit-processing)'
    )
    
    # Decision configuration
    parser.add_argument(
        '--decision-source',
        choices=['human', 'policy_based', 'hybrid'],
        default='hybrid',
        help='Audit decision source (default: hybrid)'
    )
    
    # Processing configuration
    parser.add_argument(
        '--poll-timeout',
        type=int,
        default=1000,
        help='Kafka poll timeout in milliseconds (default: 1000)'
    )
    
    parser.add_argument(
        '--learning-batch-size',
        type=int,
        default=10,
        help='Learning update batch size (default: 10)'
    )
    
    parser.add_argument(
        '--cleanup-interval',
        type=int,
        default=24,
        help='Cleanup interval in hours (default: 24)'
    )
    
    # Storage configuration
    parser.add_argument(
        '--learning-config-path',
        default='data/feedback_learning.json',
        help='Path for learning configuration (default: data/feedback_learning.json)'
    )
    
    parser.add_argument(
        '--verdict-storage-path',
        default='data/audit_verdicts.json',
        help='Path for audit verdict storage (default: data/audit_verdicts.json)'
    )
    
    # Export functionality
    parser.add_argument(
        '--export',
        help='Export audit data to specified path'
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
    
    # Handle export mode
    if args.export:
        logger.info(f"Export mode: exporting audit data to {args.export}")
        
        # Create minimal config for export
        config = create_consumer_config(args)
        consumer = Stage7Consumer(config)
        
        # Export data
        success = consumer.export_audit_data(args.export)
        if success:
            logger.info("Export completed successfully")
            sys.exit(0)
        else:
            logger.error("Export failed")
            sys.exit(1)
    
    # Log configuration
    logger.info(f"Stage-7 Audit Processing starting with mode: {args.mode}")
    logger.info(f"Kafka servers: {args.kafka_servers}")
    logger.info(f"Input topic: {args.input_topic}")
    logger.info(f"Output topic: {args.output_topic}")
    logger.info(f"Decision source: {args.decision_source}")
    logger.info(f"Learning config: {args.learning_config_path}")
    logger.info(f"Verdict storage: {args.verdict_storage_path}")
    
    try:
        if args.mode == 'audit':
            run_audit_mode(args)
        else:
            logger.error(f"Unknown mode: {args.mode}")
            sys.exit(1)
            
    except KeyboardInterrupt:
        logger.info("Stage-7 audit processing stopped by user")
    except Exception as e:
        logger.error(f"Stage-7 audit processing failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
