import json
from audit_engine import AuditEngine

def test_rules():
    with open("data/audit_verdicts.json", "r") as f:
        data = json.load(f)
        
    engine = AuditEngine()
    
    results = {"CONFIRMED": 0, "FALSE_POSITIVE": 0, "INCONCLUSIVE": 0}
    classifications = {}
    rule_counts = {}
    risk_scores = []
    
    for v in data.get("verdicts", []):
        case_data = v.get("metadata", {}).get("audit_metadata", {}).get("case_data", {})
        if not case_data:
            continue
            
        risk_scores.append(case_data.get("risk_score", 0))
            
        decision = engine.evaluate_case(case_data)
        
        results[decision.verdict.value] += 1
        cls = decision.classification.value
        classifications[cls] = classifications.get(cls, 0) + 1
        
        rule_id = decision.metadata.get("rule_id", "NO_RULE")
        rule_counts[rule_id] = rule_counts.get(rule_id, 0) + 1
        
    print("--- Verdict Distribution ---")
    for k, v in results.items():
        print(f"{k}: {v}")
        
    avg_risk = sum(risk_scores) / len(risk_scores) if risk_scores else 0
    print(f"\nAverage Risk Score of cases: {avg_risk:.2f}")
    print(f"Min Risk Score: {min(risk_scores):.2f}")
    print(f"Max Risk Score: {max(risk_scores):.2f}")
        
    print("\n--- Classification Distribution ---")
    for k, v in classifications.items():
        print(f"{k}: {v}")
        
    print("\n--- Rule Matches ---")
    for k, v in rule_counts.items():
        print(f"{k}: {v}")

if __name__ == "__main__":
    test_rules()
