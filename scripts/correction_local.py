"""Optional local MLX adapter. Replay never imports the model runtime."""

import hashlib
import os
import sys
import time
from importlib.metadata import version


def fingerprints(paths):
    identities, weights = [], []
    for path in paths:
        if not (path / "config.json").is_file() or not list(path.glob("*.safetensors")):
            raise ValueError("expected a local MLX checkpoint")
        identity = hashlib.sha256()
        weight = hashlib.sha256()
        for name in ("mlx", "mlx-lm", "transformers", "tokenizers"):
            identity.update(f"{name}={version(name)}\n".encode())
        for file in sorted(path.iterdir()):
            if file.suffix not in {".safetensors", ".json", ".txt", ".model", ".jinja"}:
                continue
            content = hashlib.sha256()
            with file.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    content.update(chunk)
            if file.suffix == ".safetensors":
                weight.update(content.digest())
            identity.update(file.name.encode() + b"\x00" + content.digest())
        identities.append(identity.hexdigest())
        weights.append(weight.hexdigest())
    if len(set(weights)) != len(weights):
        raise ValueError("duplicate checkpoint weights")
    return identities


def local_model(path, policy):
    os.environ["HF_HUB_OFFLINE"] = "1"
    from mlx import core as mx
    from mlx_lm import load, stream_generate
    from mlx_lm.sample_utils import make_sampler

    model, tokenizer = load(
        path.resolve(), tokenizer_config={"trust_remote_code": False}
    )
    sampler = make_sampler(temp=policy["temperature"])

    def generate(messages, seed):
        mx.random.seed(seed)
        start = time.perf_counter()
        try:
            prompt = tokenizer.apply_chat_template(
                messages,
                tokenize=True,
                add_generation_prompt=True,
                enable_thinking=policy["thinking"],
            )
            # One output token. Measure a complete, decoded first action,
            # including tokenization, without model load or warm-up time.
            (response,) = stream_generate(
                model,
                tokenizer,
                prompt,
                max_tokens=policy["max_tokens"],
                sampler=sampler,
            )
            answer = response.text
            tokens = response.prompt_tokens + response.generation_tokens
            error = False
        except (RuntimeError, ValueError) as exc:
            answer, tokens, error = "", 0, True
            print(f"Inference failed: {type(exc).__name__}", file=sys.stderr)
        return {
            "answer": answer,
            "requests": 1,
            "error": error,
            "tokens": tokens,
            "latency_ms": (time.perf_counter() - start) * 1000,
        }

    warmup = [{"role": "user", "content": "Choose a fruit. A. Apple B. Chair"}]
    if generate(warmup, policy["seed"])["error"]:
        raise RuntimeError("local inference warm-up failed")
    return generate
