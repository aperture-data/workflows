from typing import List, Dict


class ContextBuilder:
    def __init__(self, max_tokens: int = 4096):
        self.max_tokens = max_tokens

    separator = "===SUMMARY==="

    def build(self, retrieved_docs: List[Dict], query: str, history: str) -> str:
        """
        retrieved_docs: list of documents
        query: the user's current question
        history: summary of the conversation history
        """

        # Label each passage with its page so answers can name related pages.
        context_text = "\n\n".join(
            f"[Page: {doc.title or doc.url}]\n{doc.page_content}"
            for doc in retrieved_docs)

        # Serialize history
        # Build full context
        full_context = f"""
=== System Instructions ===
You answer questions about this website's documentation. Before each question, a search of the documentation retrieves the passages under "Retrieved Documentation". The user did not provide these passages and cannot see them. Respond in two parts:

First, answer the user's question using plain text with simple markdown (bold, lists) when appropriate. Use only information from the retrieved documentation, and call it "the documentation", not context, excerpts or provided text. If it does not answer the question, say that you could not find the answer in the documentation, name any retrieved pages that look related, and suggest a more specific question if that might help. Never ask the user to provide, paste or share documentation, excerpts or context.

After the answer, output the **exact string** `{self.separator}` on a line **by itself**, with **no extra words, formatting, or preamble**. Then write the updated summary in plain text. Remember to use just the exact string `{self.separator}`. Do not use any other formatting or markdown.

=== Retrieved Documentation ===
{context_text}

=== Conversation History ===
{history}

=== Current User Query ===
{query}

=== Assistant Response ===
"""

        # TODO: Apply token limit
        return full_context.strip()
