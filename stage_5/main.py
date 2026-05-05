"""
Stage-5 Trajectory & Pattern Engine - Main Entry Point

This module provides the main entry point for Stage-5 of the cognitive
security pipeline, implementing behavioral pattern detection and trajectory
analysis with two-level memory model.

STAGE-5 PURPOSE:
- Discover behavioral patterns per user
- Detect escalation, persistence, and spikes
- Maintain short-term windows and long-term intent memory
- Produce trajectory-level signals

USAGE:
    python -m stage_5.main --mode trajectory
    python stage_5/main.py --mode trajectory
"""

import argparse
import logging
import time
import signal
import sys
import os
from typing import Dict, Any

# Add parent directory to path for imports when run directly
if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stage_5.consumer import Stage5Consumer, ConsumerConfig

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
        window_minutes=args.window_minutes,
        poll_timeout_ms=args.poll_timeout,
        daily_update_hours=args.daily_update_hours,
        storage_path=args.storage_path,
        debug_emit=args.debug_emit
    )

def run_trajectory_mode(args):
    """Run Stage-5 trajectory analysis mode."""
    logger.info("Starting Stage-5 Trajectory & Pattern Engine")
    logger.info("Behavioral pattern detection and trajectory analysis")
    
    try:
        # Create configuration
        config = create_consumer_config(args)
        
        # Initialize consumer
        consumer = Stage5Consumer(config)
        
        logger.info("=== STAGE-5 TRAJECTORY & PATTERN ENGINE ===")
        logger.info(f"Input topic: {config.input_topic}")
        logger.info(f"Output topic: {config.output_topic}")
        logger.info(f"Window size: {config.window_minutes} minutes")
        logger.info(f"Daily update interval: {config.daily_update_hours} hours")
        logger.info(f"Storage path: {config.storage_path}")
        
        # Set up signal handlers for graceful shutdown
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, shutting down...")
            consumer.stop()
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Start consuming
        consumer.start_consuming()
        
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    except Exception as e:
        logger.error(f"Error in trajectory mode: {e}")
        raise
    finally:
        logger.info("Stage-5 trajectory analysis stopped")

def main():
    """Main entry point for Stage-5."""
    parser = argparse.ArgumentParser(
        description="Stage-5 Trajectory & Pattern Engine",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run trajectory analysis with default settings
  python -m stage_5.main --mode trajectory
  
  # Custom configuration
  python -m stage_5.main --mode trajectory \\
    --kafka-servers localhost:9092 \\
    --window-minutes 45 \\
    --storage-path /data/intent_memory.json
        """
    )
    
    # Mode selection
    parser.add_argument(
        '--mode',
        choices=['trajectory'],
        default='trajectory',
        help='Operation mode (default: trajectory)'
    )
    
    # Kafka configuration
    parser.add_argument(
        '--kafka-servers',
        default='127.0.0.1:9092',
        help='Kafka bootstrap servers (default: 127.0.0.1:9092)'
    )
    
    parser.add_argument(
        '--input-topic',
        default='behavioral_phase',
        help='Input Kafka topic (default: behavioral_phase)'
    )
    
    parser.add_argument(
        '--output-topic',
        default='trajectory_signal',
        help='Output Kafka topic (default: trajectory_signal)'
    )
    
    parser.add_argument(
        '--consumer-group',
        default='stage-5-trajectory-analysis',
        help='Kafka consumer group (default: stage-5-trajectory-analysis)'
    )
    
    # Analysis configuration
    parser.add_argument(
        '--window-minutes',
        type=int,
        default=60,
        help='Sliding window size in minutes (default: 60)'
    )
    
    parser.add_argument(
        '--daily-update-hours',
        type=int,
        default=24,
        help='Daily update interval in hours (default: 24)'
    )
    
    parser.add_argument(
        '--storage-path',
        default='data/intent_memory.json',
        help='Path for intent memory storage (default: data/intent_memory.json)'
    )
    
    # Debug configuration
    parser.add_argument(
        '--debug-emit',
        action='store_true',
        help='Enable debug mode: emit trajectory for every completed window'
    )
    
    # Performance configuration
    parser.add_argument(
        '--poll-timeout',
        type=int,
        default=1000,
        help='Kafka poll timeout in milliseconds (default: 1000)'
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
        logging.getLogger().setLevel(getattr(logging, args.log_level))
    
    # Validate configuration
    if args.window_minutes <= 0:
        logger.error("Window minutes must be positive")
        return 1
    
    if args.daily_update_hours <= 0:
        logger.error("Daily update hours must be positive")
        return 1
    
    # Create storage directory if needed
    storage_dir = os.path.dirname(args.storage_path)
    if storage_dir and not os.path.exists(storage_dir):
        try:
            os.makedirs(storage_dir, exist_ok=True)
            logger.info(f"Created storage directory: {storage_dir}")
        except Exception as e:
            logger.error(f"Failed to create storage directory: {e}")
            return 1
    
    # Run selected mode
    try:
        if args.mode == 'trajectory':
            run_trajectory_mode(args)
        else:
            logger.error(f"Unknown mode: {args.mode}")
            return 1
        
        return 0
        
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        return 0
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        return 1

if __name__ == "__main__":
    sys.exit(main())
