## 1.8.0

- **Settle now:** skip the waiting time for a file you know is completely copied, or use **Settle all now** when several are waiting. With automatic upload on, the upload starts right away.
- A file that is still being written is refused, and a file that changes again before it uploads goes back to waiting.
- Also in the API (`POST /api/v1/pending/settle`) and for AI assistants (`settle_files`).
