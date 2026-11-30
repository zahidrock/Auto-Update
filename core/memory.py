# -*- coding: utf-8 -*-
"""
Memory Module - Neural Memory & Success Weighting
Tracks learned patterns and weights for intelligent source selection.
"""
from __future__ import annotations

import json
from typing import Dict, Any, List, Optional
from datetime import datetime

from . import config
from .database import Database


class NeuralMemory:
    """Manages learned patterns, success weights, and intelligent selection."""

    def __init__(self, db: Database):
        self.db = db

    def learn_from_result(self, source_type: str, category: str, success: bool, metadata: Dict = None):
        """Learn from a source's success/failure and update weights."""
        weight_key = f"{source_type}:{category}"
        
        # Get current weight
        current_weight = float(self.db.get_memory(weight_key) or "1.0")
        
        if success:
            # Increase weight on success
            new_weight = min(current_weight + 0.1, 5.0)
        else:
            # Decrease weight on failure
            new_weight = max(current_weight - 0.2, 0.1)
        
        self.db.set_memory(weight_key, str(new_weight), weight=new_weight, category=category)
        
        # Also store metadata if provided
        if metadata:
            for key, value in metadata.items():
                meta_key = f"{weight_key}:{key}"
                self.db.set_memory(meta_key, str(value), weight=new_weight, category=category)

    def get_weight(self, source_type: str, category: str) -> float:
        """Get the learned weight for a source-type/category combination."""
        weight_key = f"{source_type}:{category}"
        weight_str = self.db.get_memory(weight_key)
        return float(weight_str) if weight_str else 1.0

    def get_top_sources(self, category: str, limit: int = 5) -> List[Dict]:
        """Get top-weighted sources for a given category."""
        memories = self.db.get_top_memories(category=category, limit=limit*2)
        results = []
        for mem in memories:
            key = mem["key"]
            # Parse key to get source type and category
            parts = key.rsplit(":", 1)
            if len(parts) == 2:
                source_type, cat = parts
                if cat == category:
                    results.append({
                        "source_type": source_type,
                        "weight": mem["weight"],
                        "key": key
                    })
        # Sort by weight and return top limit
        results.sort(key=lambda x: float(x["weight"]), reverse=True)
        return results[:limit]

    def reset_weight(self, source_type: str, category: str):
        """Reset the weight for a source-type/category to default."""
        weight_key = f"{source_type}:{category}"
        self.db.set_memory(weight_key, "1.0", weight=1.0, category=category)

    def get_all_weights(self, category: str = "") -> Dict[str, float]:
        """Get all learned weights, optionally filtered by category."""
        memories = self.db.get_top_memories(category=category or "", limit=100)
        weights = {}
        for mem in memories:
            key = mem["key"]
            weight = float(mem["weight"])
            weights[key] = weight
        return weights


# Global instance
memory_manager = None


def init_memory(db: Database):
    """Initialize the global memory manager."""
    global memory_manager
    memory_manager = NeuralMemory(db)
