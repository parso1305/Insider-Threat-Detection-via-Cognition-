# Stage-5 Trajectory & Pattern Engine

## Overview

Stage-5 implements behavioral pattern detection and trajectory analysis for the cognitive security pipeline. It discovers behavioral patterns per user, detects escalation, persistence, and spikes, and maintains both short-term behavioral windows and long-term user intent memory.

## Architecture

### Two-Level Memory Model

Stage-5 implements a sophisticated two-level memory architecture:

1. **Short-term Window** - Sliding window for recent behavior changes (30-60 minutes)
2. **Long-term Intent Memory** - Persistent storage with exponential decay (weeks/months)

### Components

- **short_window.py** - Per-user sliding window logic and feature extraction
- **trajectory.py** - Pattern detection and trajectory classification
- **intent_memory.py** - Long-term intent storage with decay and persistence
- **consumer.py** - Kafka consumer for behavioral_phase events
- **producer.py** - Kafka producer for trajectory_signal events
- **main.py** - Entry point and orchestration

## Features

### Short-term Pattern Detection

- **Phase Progression** - Net phase change over time window
- **Persistence** - Time continuously spent at same or higher phase
- **Acceleration** - Spike detection (Δphase / Δtime)
- **Regression Count** - Number of backward transitions
- **Volatility** - Number of phase changes per window

### Long-term Intent Memory

- **Persistent Storage** - Survives across restarts
- **Exponential Decay** - α ≈ 0.90-0.98 for smooth updates
- **Confidence Tracking** - Increases with stability, decreases with oscillation
- **Daily Summaries** - Aggregates short-term behavior into daily intent scores

### Trajectory Classification

- **ESCALATING** - Progressive phase advancement without regressions
- **STABLE** - Consistent behavior patterns
- **FLUCTUATING** - Oscillating between phases

### Progression Speed

- **FAST** - Rapid phase changes (>0.1 phase/minute)
- **NORMAL** - Expected progression rate (0.01-0.1 phase/minute)
- **SLOW** - Gradual changes (<0.01 phase/minute)

### Volatility Assessment

- **LOW** - Few phase changes (<5 per window)
- **HIGH** - Frequent phase transitions (≥5 per window)

## Installation & Setup

### Dependencies

```bash
pip install kafka-python numpy
```

### Configuration

Stage-5 uses command-line arguments for configuration:

```bash
# Basic usage
python -m stage_5.main --mode trajectory

# Custom configuration
python -m stage_5.main --mode trajectory \
  --kafka-servers localhost:9092 \
  --window-minutes 45 \
  --daily-update-hours 12 \
  --storage-path /data/intent_memory.json
```

### Environment Variables

- `KAFKA_BOOTSTRAP_SERVERS` - Kafka bootstrap servers
- `STAGE5_STORAGE_PATH` - Intent memory storage path
- `STAGE5_LOG_LEVEL` - Logging level (DEBUG/INFO/WARNING/ERROR)

## Usage

### Running Stage-5

```bash
# As module (recommended)
cd /home/parth/projects/Insider_threat
source venvs/kafka-env/bin/activate
python -m stage_5.main --mode trajectory

# Direct execution
python stage_5/main.py --mode trajectory
```

### Command Line Options

| Option | Default | Description |
|--------|---------|-------------|
| `--mode` | `trajectory` | Operation mode |
| `--kafka-servers` | `127.0.0.1:9092` | Kafka bootstrap servers |
| `--input-topic` | `behavioral_phase` | Input Kafka topic |
| `--output-topic` | `trajectory_signal` | Output Kafka topic |
| `--window-minutes` | `60` | Sliding window size in minutes |
| `--daily-update-hours` | `24` | Daily update interval in hours |
| `--storage-path` | `data/intent_memory.json` | Intent memory storage path |
| `--poll-timeout` | `1000` | Kafka poll timeout in milliseconds |
| `--log-level` | `INFO` | Logging level |

## Input/Output Schemas

### Input (behavioral_phase)

```json
{
  "t": <timestamp>,
  "user": <user_id>,
  "state": <phase>,
  "state_probabilities": {
    "BENIGN_BASELINE": <float>,
    "EXPLORATORY": <float>,
    "RECON": <float>,
    "PREPARATION": <float>,
    "EXECUTION": <float>
  },
  "log_likelihood": <float>
}
```

### Output (trajectory_signal)

```json
{
  "user": <user_id>,
  "current_phase": <phase>,
  "trajectory": "ESCALATING | STABLE | FLUCTUATING",
  "persistence_minutes": <int>,
  "progression_speed": "FAST | NORMAL | SLOW",
  "volatility": "LOW | HIGH",
  "intent_score": <float>,
  "intent_confidence": <float>,
  "timestamp": <timestamp>
}
```

## Phase Mapping

| Phase | Ordinal | Description |
|-------|---------|-------------|
| BENIGN_BASELINE | 0 | Normal baseline behavior |
| EXPLORATORY | 1 | Information gathering |
| RECON | 2 | Reconnaissance activities |
| PREPARATION | 3 | Attack preparation |
| EXECUTION | 4 | Attack execution |

## Intent Labels

| Label | Score Range | Description |
|-------|-------------|-------------|
| UNKNOWN | 0.0-0.2 | Insufficient data |
| LOW | 0.2-0.4 | Low risk intent |
| MEDIUM | 0.4-0.6 | Medium risk intent |
| HIGH | 0.6-0.8 | High risk intent |
| CRITICAL | 0.8-1.0 | Critical risk intent |

## Memory Management

### Short-term Windows

- **Expiry**: Natural sliding window expiration
- **Size**: Configurable (default: 60 minutes)
- **Cleanup**: Automatic removal of old entries

### Long-term Intent

- **Persistence**: JSON file storage with atomic writes
- **Decay**: Exponential smoothing with configurable α
- **Expiry**: 30 days of inactivity
- **Updates**: Daily or configurable intervals

## Performance Considerations

### Memory Usage

- **Per-user overhead**: ~1KB for short-term window
- **Long-term storage**: ~200B per user in JSON
- **Cleanup**: Automatic expired user removal

### Kafka Integration

- **Consumer group**: `stage-5-trajectory-analysis`
- **Message ordering**: Per-user via user_id key
- **Delivery**: Reliable with acks=all
- **Compression**: gzip for output messages

### Scaling

- **Horizontal**: Multiple consumers with same group ID
- **Vertical**: Adjustable window sizes and update intervals
- **Storage**: File-based intent memory (easily replaceable with Redis)

## Monitoring & Logging

### Key Metrics

- Messages processed per second
- Active users in short-term windows
- Intent memory state count
- Trajectory distribution (ESCALATING/STABLE/FLUCTUATING)

### Log Levels

- **INFO**: General operation and significant trajectory changes
- **DEBUG**: Detailed processing and maintenance activities
- **WARNING**: Configuration and connectivity issues
- **ERROR**: Processing failures and system errors

### Important Log Messages

```
User=<id> | Phase=<phase> | Trajectory=ESCALATING | Persistence=42m | IntentScore=0.71
Stats: {"processed_messages": 1000, "active_users": 25, "intent_states": 150}
Performed daily update for user user123
```

## Troubleshooting

### Common Issues

1. **Import Errors**
   ```bash
   # Ensure proper module path
   cd /home/parth/projects/Insider_threat
   python -m stage_5.main --mode trajectory
   ```

2. **Kafka Connection Issues**
   ```bash
   # Check Kafka availability
   python -c "from kafka import KafkaConsumer; print('Kafka available')"
   ```

3. **Storage Permission Issues**
   ```bash
   # Create data directory
   mkdir -p data
   chmod 755 data
   ```

### Debug Mode

```bash
python -m stage_5.main --mode trajectory --log-level DEBUG
```

## Integration

### Upstream Dependencies

- **Stage-4 HMM** - Provides behavioral_phase events
- **Kafka Cluster** - Message transport and ordering

### Downstream Consumers

- **Stage-6** (if exists) - Alert generation and response
- **Monitoring Systems** - Trajectory metrics and dashboards
- **Analytics Platforms** - Behavioral pattern analysis

### API Compatibility

Stage-5 maintains strict schema compatibility and does not modify upstream data formats.

## Security Considerations

### Data Protection

- **No Raw Events**: Only processed trajectory signals are output
- **User Isolation**: Complete per-user data separation
- **Configurable Retention**: Automatic data expiration policies

### Operational Security

- **No Alerting**: Stage-5 does not generate security alerts
- **No ML Training**: Fixed algorithms with no automatic model updates
- **Read-only Intent**: Does not modify cognitive math or HMM logic

## Development

### Testing

```bash
# Run with mock Kafka (if kafka-python not available)
python -m stage_5.main --mode trajectory

# Unit tests (if implemented)
python -m pytest tests/stage_5/
```

### Extending Stage-5

- **Custom Features**: Extend `TrajectoryAnalyzer` class
- **Alternative Storage**: Implement `IntentMemory` interface
- **Additional Metrics**: Add to `WindowFeatures` dataclass

## License

This component is part of the cognitive security pipeline and follows the same licensing terms as the parent project.
