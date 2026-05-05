import os
import matplotlib.pyplot as plt
from datetime import datetime
import logging

logger = logging.getLogger(__name__)

class VisualizationEngine:
    def __init__(self, output_dir: str = "data/plots"):
        self.output_dir = output_dir
        os.makedirs(self.output_dir, exist_ok=True)
        self.update_counts = {}

    def should_plot(self, user_id: str, plot_every_n: int = 10) -> bool:
        count = self.update_counts.get(user_id, 0) + 1
        self.update_counts[user_id] = count
        return count % plot_every_n == 0

    def plot_user_intent(self, user_id: str, history: list):
        if not history:
            return
            
        try:
            timestamps = []
            intents = []
            
            for entry in history:
                if "timestamp" in entry and "intent" in entry:
                    dt = datetime.fromtimestamp(entry["timestamp"])
                    timestamps.append(dt)
                    intents.append(entry["intent"])
                    
            if not timestamps:
                return
                
            plt.figure(figsize=(10, 5))
            plt.plot(timestamps, intents, marker='o', linestyle='-', color='b')
            plt.title(f"Intent Score Trajectory: {user_id}")
            plt.xlabel("Time")
            plt.ylabel("Intent Score")
            plt.grid(True)
            plt.xticks(rotation=45)
            plt.tight_layout()
            
            filepath = os.path.join(self.output_dir, f"{user_id}_intent.png")
            plt.savefig(filepath)
            plt.close()
            
        except Exception as e:
            logger.error(f"Failed to generate plot for {user_id}: {e}")
