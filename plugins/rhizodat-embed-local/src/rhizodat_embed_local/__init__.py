"""CPU embedders for rhizodat: small sentence models run with ONNX Runtime.

    from rhizodat.embed import load_embedder, embed_nodes

    embedder = load_embedder("rhizodat_embed_local:MiniLM")          # English, 384
    embedder = load_embedder("rhizodat_embed_local:MultilingualE5")  # 100 languages, 384

A model's files (the ONNX graph and its tokenizer) are fetched from the Hugging
Face Hub at a pinned commit on the first embedded text, then read from the
local cache. ``model`` names the model, the commit and the file, so a vector
made by other weights is made again (``embed_nodes``). No PyTorch; CPU only.
``RHIZODAT_EMBED_THREADS`` sets the threads (default: ONNX Runtime decides).
"""

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

__all__ = [
    "E5_SMALL",
    "MINILM",
    "MiniLM",
    "ModelFiles",
    "MultilingualE5",
    "OnnxEmbedder",
    "session_options",
]


@dataclass(frozen=True, slots=True)
class ModelFiles:
    """Where a model's ONNX export lives, pinned to a commit."""

    name: str
    """The model the export was made from."""
    repo: str
    revision: str
    file: str
    dimensions: int
    license: str
    prefix: str = ""
    """Text put before every input, as the model was trained (E5: ``query: ``)."""
    max_length: int = 256


MINILM = ModelFiles(
    name="sentence-transformers/all-MiniLM-L6-v2",
    repo="Xenova/all-MiniLM-L6-v2",
    revision="751bff37182d3f1213fa05d7196b954e230abad9",
    file="onnx/model.onnx",
    dimensions=384,
    license="apache-2.0",
)
"""English; 90 MB in float32."""

E5_SMALL = ModelFiles(
    name="intfloat/multilingual-e5-small",
    repo="Xenova/multilingual-e5-small",
    revision="761b726dd34fb83930e26aab4e9ac3899aa1fa78",
    file="onnx/model_quantized.onnx",
    dimensions=384,
    license="mit",
    prefix="query: ",
)
"""About 100 languages; 118 MB, quantised to 8 bits (the float32 graph is 470 MB)."""


def session_options(threads: int | None = None) -> Any:  # noqa: ANN401 - onnxruntime.SessionOptions
    """ONNX Runtime options: ``threads`` (else ``RHIZODAT_EMBED_THREADS``, else 0, which
    lets ONNX Runtime choose) for one operator, one operator at a time."""
    import onnxruntime

    if threads is None:
        threads = int(os.environ.get("RHIZODAT_EMBED_THREADS", "0"))
    if threads < 0:
        raise ValueError(f"threads must be 0 (automatic) or more, not {threads}")
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = threads
    options.inter_op_num_threads = 1
    options.log_severity_level = 3
    return options


class OnnxEmbedder:
    """A sentence model in ONNX: tokens through the graph, mean-pooled over the real
    tokens, normalised to length 1 (cosine is then a dot product)."""

    def __init__(
        self,
        files: ModelFiles,
        *,
        threads: int | None = None,
        batch: int = 32,
        cache_dir: str | Path | None = None,
        download: bool = True,
        session: Any = None,  # noqa: ANN401 - an onnxruntime.InferenceSession, or a stand-in
        tokenizer: Any = None,  # noqa: ANN401 - a tokenizers.Tokenizer, or a stand-in
    ) -> None:
        if batch < 1:
            raise ValueError(f"batch must be at least 1, not {batch}")
        self.files = files
        self.dimensions = files.dimensions
        self.model = f"{files.name}@{files.revision[:12]}:{files.file}"
        self._threads = threads
        self._batch = batch
        self._cache_dir = cache_dir
        self._download = download
        self._session = session
        self._tokenizer = tokenizer

    def _path(self, filename: str) -> str:
        from huggingface_hub import hf_hub_download
        from huggingface_hub.errors import LocalEntryNotFoundError

        try:
            return hf_hub_download(
                self.files.repo,
                filename,
                revision=self.files.revision,
                cache_dir=self._cache_dir,
                local_files_only=not self._download,
            )
        except LocalEntryNotFoundError:
            raise FileNotFoundError(
                f"{self.files.repo}/{filename} at {self.files.revision[:12]} is not downloaded"
                " (and downloading is off)"
            ) from None

    def _load(self) -> None:
        if self._tokenizer is None:
            from tokenizers import Tokenizer

            tokenizer = Tokenizer.from_file(self._path("tokenizer.json"))
            tokenizer.enable_truncation(self.files.max_length)
            tokenizer.enable_padding()
            self._tokenizer = tokenizer
        if self._session is None:
            import onnxruntime

            self._session = onnxruntime.InferenceSession(
                self._path(self.files.file),
                sess_options=session_options(self._threads),
                providers=["CPUExecutionProvider"],
            )

    def embed(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        self._load()
        out: list[list[float]] = []
        for i in range(0, len(texts), self._batch):
            out.extend(self._embed(texts[i : i + self._batch]))
        return out

    def _embed(self, texts: list[str]) -> list[list[float]]:
        import numpy as np

        encoded = self._tokenizer.encode_batch([self.files.prefix + t for t in texts])
        ids = np.array([e.ids for e in encoded], dtype=np.int64)
        mask = np.array([e.attention_mask for e in encoded], dtype=np.int64)
        feed = {"input_ids": ids, "attention_mask": mask}
        names = {i.name for i in self._session.get_inputs()}
        if "token_type_ids" in names:
            feed["token_type_ids"] = np.array([e.type_ids for e in encoded], dtype=np.int64)
        hidden = self._session.run(None, feed)[0]
        weights = mask[..., None].astype(np.float32)
        pooled = (hidden * weights).sum(axis=1) / np.clip(weights.sum(axis=1), 1e-9, None)
        norms = np.linalg.norm(pooled, axis=1, keepdims=True)
        pooled = pooled / np.clip(norms, 1e-12, None)
        return [[float(x) for x in row] for row in pooled]


def MiniLM() -> OnnxEmbedder:
    """all-MiniLM-L6-v2: English, 384 dimensions."""
    return OnnxEmbedder(MINILM)


def MultilingualE5() -> OnnxEmbedder:
    """multilingual-e5-small (8-bit): about 100 languages, 384 dimensions."""
    return OnnxEmbedder(E5_SMALL)
