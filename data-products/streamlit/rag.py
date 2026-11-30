# rag.py — semantic search over AutoElite call transcripts

import streamlit as st
from google.cloud import bigquery
from google import genai
from google.genai import types

PROJECT_ID     = "btibert-ba882-fall26"
REGION         = "us-central1"
LOCATION       = "global"
EMBED_MODEL    = "text-embedding-005"
GEN_MODEL      = "gemini-3.8-flash"
EMBED_TABLE    = f"`{PROJECT_ID}.dev_ai_datasets.call_transcript_embeddings`"

bq_client = bigquery.Client(project=PROJECT_ID)
ai_client = genai.Client(enterprise=True, project=PROJECT_ID, location=LOCATION)


def embed_query(text: str) -> list[float]:
    resp = ai_client.models.embed_content(
        model=EMBED_MODEL,
        contents=[text],
        config=types.EmbedContentConfig(task_type="RETRIEVAL_QUERY"),
    )
    return resp.embeddings[0].values


def vector_search(embedding: list[float], top_k: int = 5) -> list[dict]:
    vec_literal = "[" + ", ".join(str(v) for v in embedding) + "]"
    sql = f"""
        SELECT
            base.transcript_id,
            base.transcript_text,
            distance
        FROM VECTOR_SEARCH(
            TABLE {EMBED_TABLE},
            'embedding',
            (SELECT {vec_literal} AS embedding),
            top_k => {top_k},
            distance_type => 'COSINE'
        )
        ORDER BY distance ASC
    """
    return bq_client.query(sql).to_dataframe().to_dict("records")


def generate_answer(question: str, chunks: list[dict]) -> str:
    context = "\n\n---\n\n".join(
        f"[Transcript {c['transcript_id']}]\n{c['transcript_text'][:4000]}"
        for c in chunks
    )
    prompt = f"""You are a sales analyst for AutoElite Motors reviewing call transcripts.
Answer the question below using the transcript excerpts provided as your primary source.
Be specific — quote or reference what reps and customers actually said where relevant.
If the transcripts are only partially helpful, answer with what you can and note the limitation.

### Question
{question}

### Transcript Excerpts
{context}

### Answer
"""
    resp = ai_client.models.generate_content(model=GEN_MODEL, contents=prompt)
    return resp.text


# ------------------------------------------------------------------------------
# UI
# ------------------------------------------------------------------------------
st.title("RAG: Call Transcript Search")
st.caption(
    "Embeds your question with **text-embedding-005**, retrieves the most relevant "
    "call transcripts from BigQuery using `VECTOR_SEARCH`, then asks Gemini to "
    "answer using only those transcripts."
)

with st.sidebar:
    st.header("Settings")
    top_k = st.slider("Transcripts to retrieve (top-k)", 1, 10, 5)

question = st.text_area("Ask a question about AutoElite call transcripts", height=100,
                         placeholder="e.g. What objections do customers raise most often?")

if st.button("Search", type="primary") and question.strip():
    with st.spinner("Embedding question..."):
        embedding = embed_query(question)

    with st.spinner(f"Searching {top_k} most relevant transcripts..."):
        chunks = vector_search(embedding, top_k=top_k)

    with st.spinner("Generating answer..."):
        answer = generate_answer(question, chunks)

    st.markdown("### Answer")
    st.write(answer)

    st.divider()
    st.markdown(f"### Retrieved Transcripts (top {top_k})")
    st.caption("These are the transcripts Gemini reasoned over.")
    for i, c in enumerate(chunks, 1):
        with st.expander(f"#{i} — Transcript {c['transcript_id']}  (distance: {c['distance']:.4f})"):
            st.text(c["transcript_text"][:3000])

with st.expander("What this page demonstrates"):
    st.markdown("""
- **Embedding**: `text-embedding-005` via Vertex AI — same model used in the dbt `call_transcript_embeddings` model
- **Vector search**: BigQuery `VECTOR_SEARCH()` against the pre-built embedding table — no external vector DB needed
- **Grounded generation**: Gemini only sees retrieved transcript text, not all 6,000+ transcripts
- **The RAG pattern**: embed → retrieve → generate. The retrieval step is what keeps the model grounded.
""")
