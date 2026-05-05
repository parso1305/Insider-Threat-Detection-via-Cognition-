# Cognitive Insider Threat Detection System

## Overview

This repository implements an advanced **Insider Threat Detection System** built on cognitive behavioral modeling. Unlike traditional security systems that rely on static rules or isolated anomaly detection, this project models **user intent and behavioral progression over time**.

The system analyzes sequences of user actions to detect patterns associated with insider threats such as:

* Data exfiltration
* Privilege misuse
* Suspicious exploration of sensitive resources

By combining **behavioral analytics, probabilistic modeling (HMM), and contextual risk scoring**, the system provides more accurate and explainable threat detection.

---

## Key Highlights

* Behavioral trajectory modeling instead of single-event analysis
* Hidden Markov Model (HMM) for phase detection
* Sensitivity-aware data access scoring
* Novelty-based anomaly detection
* Effort-based behavioral signals
* Reduced false positives via contextual reasoning
* Explainable risk scoring pipeline

---

## Problem Statement

Insider threats remain one of the most challenging cybersecurity risks because:

* Attackers operate with **valid credentials**
* Malicious actions often resemble **legitimate workflows**
* Rule-based systems generate **high false positives**
* Detection typically occurs **after damage is done**

Traditional systems fail to capture the **intent behind sequences of actions**.

---

## Proposed Approach

This system introduces a **cognitive behavioral framework** that models how users interact with systems over time.

Instead of evaluating actions independently, it builds a **behavioral trajectory** using:

* Access patterns
* Resource sensitivity
* Behavioral novelty
* Operational effort

The system then infers user intent across stages:

1. Normal Activity
2. Exploration
3. Preparation
4. Execution (Potential Threat)

---

## System Architecture

The pipeline processes user activity through multiple transformation layers:

```
Raw Logs
   ↓
Canonical Event Generation
   ↓
Cognitive Observation Vectors
   ↓
HMM Phase Inference
   ↓
Trajectory & Intent Analysis
   ↓
Risk Scoring
   ↓
Threat Alert Generation
```
![flow](https://github.com/user-attachments/assets/78ab379d-ff76-44fd-b76d-d530b32b28ae)

Each stage enriches the data with higher-level behavioral context.

---

## Project Structure

```
.
├── canonicaliser/              # Canonical event generation
├── pipeline/              # Cognitive feature extraction
├── stage4/              # HMM-based phase inference
├── stage5/              # Behavioral trajectory analysis
├── stage6/              # Risk scoring & alerting
├── math_decode/         # Mathematical explanations
├── requirements.txt
└── README.md
```

---

## Installation

Clone the repository:

```bash
git clone https://github.com/parso1305/insider-threat-detection.git
cd insider-threat-detection
```

Install dependencies:

```bash
pip install -r requirements.txt
```
run kafka over localhost and connect you logs flow there and run all the stages in series.

---

## Execution Pipeline

The system must be executed sequentially as each stage depends on the previous output.

### Step 1: Canonical Event Generation

```bash
python canonicaliser/csv_to_kafka_stream.py
python canonicaliser/canonical_conversion.py.py
```

### Step 2: Cognitive Observation Vector Generation

```bash
python pipeline/main.py
```

### Step 3: HMM Phase Inference

```bash
python stage4/main.py
```

### Step 4: Trajectory & Intent Reasoning

```bash
python stage5/main.py
```

### Step 5: Risk Scoring & Alert Generation

```bash
python stage6/main.py
```

---

## Sample Output

### Example Behavioral Progression

| Stage       | Description                    |
| ----------- | ------------------------------ |
| Normal      | Routine access patterns        |
| Exploration | Access to unfamiliar resources |
| Preparation | File aggregation / compression |
| Execution   | Suspicious data movement       |

### Example Risk Score Output

```

--- User 1: AJM0772 ---
Case ID: CASE_AJM0772_1777754786_fc0fffc0
Verdict: CONFIRMED (insider_threat)
Severity: HIGH
Confidence: 0.943

Risk Details:
- Risk Score: 71.22999999999999
- Risk Band: SUSPICIOUS
- Top Factors: Intent: 0.175, Temporal: 0.1, Persistence: 0.012
- Timeline Events: 10

Decision Reasoning:
- Evidence Summary: Policy rule 'High Risk Insider Threat' matched. Risk score: 71.2, Top factors: Intent: 0.175, Tem
poral: 0.1, Persistence: 0.012 | Risk Score: 71.2 | Top Factors: Intent: 0.175, Temporal: 0.1, Persistence: 0.012 | T
imeline Events: 10 | Recent Events: behavioral_anomaly, behavioral_anomaly, behavioral_anomaly | Decision Source: pol
icy_based | Verdict: CONFIRMED | Classification: insider_threat
- Decision Source: policy_based
- Auditor Notes: Automated decision based on rule: High Risk Insider Threat

----------------------------------------

```

---

## Evaluation Metrics

The system can be evaluated using:

* Precision / Recall
* False Positive Rate
* Detection Latency
* Behavioral Consistency

---

## Why This Approach Works

Traditional systems:

* Analyze isolated events
* Lack behavioral context

This system:

* Models **sequences and intent**
* Detects threats **before exfiltration occurs**
* Provides **interpretable reasoning** behind alerts

---

## Future Improvements

* Integration with real-time streaming pipelines (Kafka / Spark)
* Deep learning-based sequence modeling (LSTM / Transformer)
* User profiling and adaptive baselines
* Visualization dashboards for SOC teams

---

## Use Cases

* Enterprise security monitoring
* Insider threat research
* SOC automation pipelines
* Behavioral analytics experimentation

---

## Contributing

Contributions are welcome. Please:

1. Fork the repository
2. Create a feature branch
3. Submit a pull request with clear documentation

---

## License

MIT License

---

## Author Note

This project is designed to bridge the gap between **academic behavioral modeling** and **practical cybersecurity detection systems**.

It is suitable for both research exploration and industry-level experimentation.
