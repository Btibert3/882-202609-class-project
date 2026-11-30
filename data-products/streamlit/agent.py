# agent.py — LangGraph data agent with SQL + transcript search tools

import re
import pandas as pd
import streamlit as st
from google.cloud import bigquery
from google import genai
from google.genai import types
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.tools import tool
from langgraph.prebuilt import create_react_agent

PROJECT_ID  = "btibert-ba882-fall26"
REGION      = "us-central1"
LOCATION    = "global"
MARTS       = f"{PROJECT_ID}.dev_autoelite_marts"
EMBED_TABLE = f"`{PROJECT_ID}.dev_ai_datasets.call_transcript_embeddings`"
EMBED_MODEL = "text-embedding-005"

bq_client = bigquery.Client(project=PROJECT_ID)
ai_client = genai.Client(enterprise=True, project=PROJECT_ID, location=LOCATION)

# Schema context handed to the SQL-writing tool so the model knows what exists
MARTS_SCHEMA = """
BigQuery dataset: dev_autoelite_marts

Tables:
  fct_order_items(order_item_id, order_id, order_date, order_status,
                  customer_id, customer_first_name, customer_last_name, customer_state,
                  rep_id, rep_first_name, rep_last_name,
                  product_id, product_name,
                  quantity, unit_price, line_total)

  dim_customers(customer_id, first_name, last_name, email, phone, state)
  dim_products(product_id, product_name, product_description, is_active)
  dim_reps(rep_id, first_name, last_name, email, region)

Write standard SQL. Always qualify table names as `{PROJECT_ID}.dev_autoelite_marts.<table>`.
Return only the SQL — no explanation, no markdown fences.
""".format(PROJECT_ID=PROJECT_ID)


# ------------------------------------------------------------------------------
# Tools
# ------------------------------------------------------------------------------

@tool
def query_database(question: str) -> str:
    """Answer a business question by writing and running SQL against the AutoElite
    marts layer in BigQuery. Returns the result as a markdown table.
    Use this for questions about orders, revenue, products, customers, or sales reps."""
    prompt = f"""You are a BigQuery SQL expert. Write a SQL query to answer the question below.

{MARTS_SCHEMA}

Question: {question}

SQL:"""
    resp = ai_client.models.generate_content(
        model="gemini-3.8-flash", contents=prompt
    )
    sql = re.sub(r"```(?:sql)?|```", "", resp.text).strip()

    try:
        df = bq_client.query(sql).to_dataframe()
        # stash in session state so the UI can render it
        st.session_state.setdefault("agent_dataframes", []).append(
            {"question": question, "sql": sql, "df": df}
        )
        return df.to_markdown(index=False)
    except Exception as e:
        return f"SQL execution error: {e}\n\nGenerated SQL:\n{sql}"


@tool
def search_transcripts(question: str) -> str:
    """Search AutoElite call transcripts semantically and return relevant excerpts.
    Use this for questions about customer conversations, objections, rep behaviour,
    complaints, or anything that would be found in a sales call."""
    resp = ai_client.models.embed_content(
        model=EMBED_MODEL,
        contents=[question],
        config=types.EmbedContentConfig(task_type="RETRIEVAL_QUERY"),
    )
    vec = resp.embeddings[0].values
    vec_literal = "[" + ", ".join(str(v) for v in vec) + "]"

    sql = f"""
        SELECT base.transcript_id, base.transcript_text, distance
        FROM VECTOR_SEARCH(
            TABLE {EMBED_TABLE},
            'embedding',
            (SELECT {vec_literal} AS embedding),
            top_k => 5,
            distance_type => 'COSINE'
        )
        ORDER BY distance ASC
    """
    rows = bq_client.query(sql).to_dataframe().to_dict("records")
    return "\n\n---\n\n".join(
        f"[Transcript {r['transcript_id']}]\n{r['transcript_text'][:1500]}"
        for r in rows
    )


# ------------------------------------------------------------------------------
# LangGraph agent
# ------------------------------------------------------------------------------

@st.cache_resource
def get_agent():
    llm = ChatGoogleGenerativeAI(
        model="gemini-3.8-flash",
        project=PROJECT_ID,
        location=LOCATION,
    )
    return create_react_agent(llm, tools=[query_database, search_transcripts])


# ------------------------------------------------------------------------------
# UI
# ------------------------------------------------------------------------------

st.title("AI Data Agent")
st.caption(
    "A LangGraph agent with two tools: **query_database** (Text-to-SQL → BigQuery) "
    "and **search_transcripts** (RAG over call transcripts). "
    "The agent decides which tool(s) to call based on your question."
)

if "messages" not in st.session_state:
    st.session_state.messages = []
if "agent_dataframes" not in st.session_state:
    st.session_state.agent_dataframes = []  # tracks SQL results this session for dedup

def maybe_render_chart(df: pd.DataFrame) -> None:
    """Render a bar chart when there's at least one string col and one numeric col with >1 row."""
    numeric_cols = df.select_dtypes("number").columns.tolist()
    str_cols     = df.select_dtypes("object").columns.tolist()
    if len(df) > 1 and numeric_cols and str_cols:
        st.bar_chart(df.set_index(str_cols[0])[numeric_cols[-1]])


# render chat history
for msg in st.session_state.messages:
    with st.chat_message(msg["role"]):
        st.markdown(msg["content"])
        if "df" in msg:
            with st.expander("Query result", expanded=False):
                st.code(msg["sql"], language="sql")
                st.dataframe(msg["df"], width="stretch")
            maybe_render_chart(msg["df"])

if prompt := st.chat_input("Ask anything about AutoElite data or call transcripts..."):
    st.session_state.messages.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.markdown(prompt)

    with st.chat_message("assistant"):
        agent = get_agent()
        history = [
            ("human" if m["role"] == "user" else "assistant", m["content"])
            for m in st.session_state.messages
        ]
        response = agent.invoke({"messages": history})

        # show tool call steps
        steps = []
        for msg in response["messages"]:
            role = getattr(msg, "type", "")
            if role == "tool":
                snippet = str(msg.content)[:300]
                steps.append(f"**Tool called:** `{msg.name}`\n\n> {snippet}…")
            elif hasattr(msg, "tool_calls") and msg.tool_calls:
                for tc in msg.tool_calls:
                    steps.append(f"**Agent calling:** `{tc['name']}` with args `{tc['args']}`")

        if steps:
            with st.expander("Agent steps", expanded=False):
                for s in steps:
                    st.markdown(s)
                    st.divider()

        # content can be a string or a list of content blocks
        raw = response["messages"][-1].content
        if isinstance(raw, list):
            final = " ".join(
                block["text"] if isinstance(block, dict) else str(block)
                for block in raw
            )
        else:
            final = str(raw)

        st.markdown(final)

        # if the SQL tool ran, render the dataframe + chart inline
        msg_record = {"role": "assistant", "content": final}
        if st.session_state.agent_dataframes:
            last = st.session_state.agent_dataframes[-1]
            with st.expander("Query result", expanded=False):
                st.code(last["sql"], language="sql")
                st.dataframe(last["df"], width="stretch")
            maybe_render_chart(last["df"])
            msg_record["df"]  = last["df"]
            msg_record["sql"] = last["sql"]

        st.session_state.messages.append(msg_record)

if st.button("Clear conversation"):
    st.session_state.messages          = []
    st.session_state.agent_dataframes  = []
    st.rerun()

with st.expander("What this page demonstrates"):
    st.markdown("""
- **LangGraph `create_react_agent`**: wires tools into a think → call → think loop automatically
- **Tool calling**: the agent decides which tool fits the question — SQL for structured data, RAG for transcript content
- **Text-to-SQL**: Gemini writes BigQuery SQL from a natural language question, executes it, renders a chart
- **Tool extensibility**: each `@tool` function could be a deployed Cloud Run endpoint instead of inline code —
  the agent wouldn't know the difference. That's the production pattern.
""")
