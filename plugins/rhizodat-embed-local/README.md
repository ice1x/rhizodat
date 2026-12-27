# rhizodat-embed-local

CPU embedders for [rhizodat](https://github.com/ice1x/rhizodat): small
sentence models run with ONNX Runtime, no PyTorch.

```bash
pip install rhizodat-embed-local
rhizodat embed --store graph --label Bug --text title --model rhizodat_embed_local:MiniLM
```

- `rhizodat_embed_local:MiniLM`: all-MiniLM-L6-v2, English, 384 dimensions.
- `rhizodat_embed_local:MultilingualE5`: multilingual-e5-small (8-bit), about
  100 languages, 384 dimensions.

The weights are fetched from the Hugging Face Hub at a pinned commit on first
use. Each vector records the model, the commit and the file. Recall, speed and
memory: `python -m rhizodat_embed_local.bench`, and
[the embeddings guide](https://github.com/ice1x/rhizodat/blob/main/docs/guide/embeddings.md).

Model licences: all-MiniLM-L6-v2 Apache-2.0, multilingual-e5-small MIT.
