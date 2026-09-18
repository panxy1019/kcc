"""Guard the audited Ascend CPU-to-NPU embedding copy, without changing weights."""
import ast
import hashlib
import os
import tempfile
from pathlib import Path


SOURCE = Path("/vllm-workspace/vllm/vllm/model_executor/layers/vocab_parallel_embedding.py")
SOURCE_SHA256 = "48c6fdc736e89f44b13b41fb4c100403cf0e3ebaaac90c0ef5346aa3da4be5a6"
ANCHOR = "        param[: loaded_weight.shape[0]].data.copy_(loaded_weight)\n"
GUARDED = (
    "        # Ascend: safetensors mmap buffers can have unaligned addresses.\n"
    "        if loaded_weight.device.type == \"cpu\" and loaded_weight.data_ptr() % 64:\n"
    "            loaded_weight = loaded_weight.clone()\n"
    + ANCHOR
)


def guarded_source(source, expected_sha256=SOURCE_SHA256):
    digest = hashlib.sha256(source.encode()).hexdigest()
    if source.count(GUARDED) == 1:
        pristine = source.replace(GUARDED, ANCHOR, 1)
        if hashlib.sha256(pristine.encode()).hexdigest() == expected_sha256:
            return source, "already_applied"
    if digest != expected_sha256 or source.count(ANCHOR) != 1:
        raise RuntimeError("Unaudited vLLM embedding source; refusing alignment guard")
    modified = source.replace(ANCHOR, GUARDED, 1)
    ast.parse(modified)
    return modified, "applied"


def apply_guard(path=SOURCE):
    source = path.read_text()
    modified, status = guarded_source(source)
    if modified != source:
        fd, name = tempfile.mkstemp(prefix=".embedding-copy-", dir=path.parent)
        try:
            with os.fdopen(fd, "w") as stream:
                stream.write(modified)
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(name, path.stat().st_mode & 0o777)
            os.replace(name, path)
        finally:
            if os.path.exists(name):
                os.unlink(name)
    return {"guard": "cpu_embedding_alignment_v1", "status": status,
            "source_sha256": SOURCE_SHA256,
            "runtime_sha256": hashlib.sha256(modified.encode()).hexdigest()}
