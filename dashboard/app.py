"""
Dashboard (Person C, PLAN.md Day 2 shell, Day 10-11 live).

Shows live pipeline metrics, the agent decision timeline with reasoning
traces, and a toggle between local (Ollama) and cloud LLM backends.

Run with:
    streamlit run app.py
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pandas as pd
import redis
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from agents.contracts import MetricSnapshot  # noqa: E402
from agents.knowledge_base import KnowledgeBase  # noqa: E402

st.set_page_config(page_title="Self-Adaptive Pipeline", layout="wide")
st.title("Self-Adaptive Agentic Data Pipeline")

METRICS_KEY = "bda:metrics:latest"


@st.cache_resource
def get_redis() -> redis.Redis:
    return redis.Redis(host="localhost", port=6379, decode_responses=True)


def load_latest_snapshot() -> MetricSnapshot | None:
    raw = get_redis().get(METRICS_KEY)
    if raw is None:
        return None
    return MetricSnapshot.from_dict(json.loads(raw))


def load_decision_timeline(n: int = 50) -> pd.DataFrame:
    kb = KnowledgeBase()
    experiences = kb.recent(n)
    if not experiences:
        return pd.DataFrame()
    rows = [
        {
            "time": pd.to_datetime(e.ts, unit="s"),
            "action": e.decision.action,
            "value": e.decision.value,
            "proposed_by": e.decision.proposed_by,
            "reason": e.decision.reason,
        }
        for e in experiences
    ]
    return pd.DataFrame(rows)


# TODO (Person C, Day 10-11): replace this placeholder layout with live
# charts (st.line_chart on a rolling metrics buffer) and a local/cloud LLM
# toggle wired to agents/reasoner.py's LLMClient selection.

snapshot = load_latest_snapshot()
col1, col2 = st.columns(2)

with col1:
    st.subheader("Latest metrics")
    if snapshot is None:
        st.info("No metrics yet -- start metrics-exporter/exporter.py")
    else:
        st.json(snapshot.to_dict())

with col2:
    st.subheader("Agent decision timeline")
    df = load_decision_timeline()
    if df.empty:
        st.info("No decisions logged yet -- start agents/kernel.py")
    else:
        st.dataframe(df, use_container_width=True)

st.caption(f"Last refreshed: {time.strftime('%H:%M:%S')}")
