import httpx
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

KNOWN_SIGNATURES = {
    "Network_Timeout_Chaos": "ReadTimeout ConnectTimeout connection timed out latency threshold exceeded",
    "Upstream_5xx_Server_Error": "502 Bad Gateway 503 Service Unavailable 500 Internal Server Error",
    "Contract_Assertion_Mismatch": "Expected status 200 but received 400 401 403 404 schema mismatch",
    "Upstream_Dependency_Blocked": "Skipped because parent dependency task failed in earlier wave",
}

class FailureTriager:
    def __init__(self, ollama_url: str = "http://127.0.0.1:11434/api/generate", model: str = "gemma4:e4b"):
        self.ollama_url = ollama_url
        self.model = model
        self.labels = list(KNOWN_SIGNATURES.keys())
        self.vectorizer = TfidfVectorizer()
        self.sig_matrix = self.vectorizer.fit_transform(list(KNOWN_SIGNATURES.values()))

    def classify_error(self, error_trace: str) -> str:
        if not error_trace:
            return "None"

        # Tier 1: Fast deterministic TF-IDF Cosine Similarity (<5ms)
        query_vec = self.vectorizer.transform([error_trace])
        sims = cosine_similarity(query_vec, self.sig_matrix).flatten()
        best_idx = int(sims.argmax())
        if sims[best_idx] >= 0.25:
            return self.labels[best_idx]

        # Tier 2: Local Ollama semantic fallback (if Ollama is running)
        try:
            prompt = (
                "Classify this software test failure trace into a 2-to-4 word snake_case category "
                "(e.g., Auth_Token_Expired, DNS_Resolution_Error). Reply ONLY with the category name:\n"
                f"{error_trace[:400]}"
            )
            resp = httpx.post(
                self.ollama_url,
                json={"model": self.model, "prompt": prompt, "stream": False},
                timeout=2.5,
            )
            if resp.status_code == 200:
                tag = resp.json().get("response", "").strip().splitlines()[0]
                clean_tag = "".join(c for c in tag if c.isalnum() or c == "_")
                if clean_tag:
                    return f"AI_{clean_tag[:32]}"
        except Exception:
            pass

        return "Unclassified_Runtime_Fault"