"""Gemini for the personas that set Persona.model to a gemini-* model.

The graph keeps every conversation in Ollama's message shape (role / content / tool_calls /
tool_name), so the tools node, the routing and the checkpoints don't care which model answered.
This module translates that history into Gemini contents, makes the call, and hands back an
Ollama-shaped assistant message plus Ollama-style token counts for the token tracker.
"""
import base64
import os
import time
from typing import Callable

from google import genai
from google.genai import types
from ollama._utils import convert_function_to_tool

_client: genai.Client | None = None


def is_gemini(model: str | None) -> bool:
    return bool(model) and model.lower().startswith("gemini")


def client() -> genai.Client:
    """Made on first use, after main.py has loaded GEMINI_API_KEY from bridge/.env."""
    global _client
    if _client is None:
        key = os.getenv("GEMINI_API_KEY")
        if not key:
            raise RuntimeError("GEMINI_API_KEY is not set (bridge/.env)")
        _client = genai.Client(api_key=key)
    return _client


def _declarations(tools: list[Callable]) -> list[types.Tool]:
    """Same JSON schema Ollama builds from the function signature and docstring."""
    decls = []
    for fn in tools:
        f = convert_function_to_tool(fn).function
        decls.append(types.FunctionDeclaration(
            name=f.name, description=f.description or "",
            parameters_json_schema=f.parameters.model_dump(exclude_none=True) if f.parameters else None))
    return [types.Tool(function_declarations=decls)] if decls else []


def _contents(messages: list[dict]) -> tuple[str | None, list[types.Content]]:
    """Ollama-shaped history -> (system instruction, Gemini contents).

    Consecutive tool results become one user turn, since Gemini wants every function response
    for a turn's calls together."""
    system: list[str] = []
    contents: list[types.Content] = []
    for m in messages:
        role = m.get("role")
        if role == "system":
            system.append(m.get("content") or "")
        elif role == "user":
            contents.append(types.Content(role="user", parts=[types.Part(text=m.get("content") or "")]))
        elif role == "assistant":
            parts = [types.Part(text=m["content"])] if m.get("content") else []
            for tc in m.get("tool_calls") or []:
                fn = tc["function"]
                sig = tc.get("thought_signature")
                parts.append(types.Part(
                    function_call=types.FunctionCall(name=fn["name"], args=dict(fn.get("arguments") or {})),
                    thought_signature=base64.b64decode(sig) if sig else None))
            contents.append(types.Content(role="model", parts=parts or [types.Part(text="")]))
        elif role == "tool":
            part = types.Part(function_response=types.FunctionResponse(
                name=m.get("tool_name") or "tool", response={"result": m.get("content") or ""}))
            if contents and contents[-1].role == "user" and contents[-1].parts \
                    and contents[-1].parts[-1].function_response is not None:
                contents[-1].parts.append(part)
            else:
                contents.append(types.Content(role="user", parts=[part]))
    return ("\n\n".join(system) or None), contents


async def gemini_chat(model: str, messages: list[dict], tools: list[Callable]) -> tuple[dict, dict]:
    """One Gemini turn. Returns (assistant message in Ollama shape, Ollama-style usage counts)."""
    system, contents = _contents(messages)
    config = types.GenerateContentConfig(
        system_instruction=system,
        tools=_declarations(tools) or None,
        # The graph runs the tools itself (make_tools), so the SDK must only report the calls.
        automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
        # Thought summaries, shown on each step like Ollama's thinking.
        thinking_config=types.ThinkingConfig(include_thoughts=True),
    )
    started = time.monotonic_ns()
    resp = await client().aio.models.generate_content(model=model, contents=contents, config=config)
    elapsed = time.monotonic_ns() - started

    text: list[str] = []
    thoughts: list[str] = []
    calls: list[dict] = []
    cand = resp.candidates[0] if resp.candidates else None
    for part in (cand.content.parts if cand and cand.content and cand.content.parts else []):
        if part.thought:
            if part.text:
                thoughts.append(part.text)
            continue
        if part.function_call:
            call = {"function": {"name": part.function_call.name, "arguments": dict(part.function_call.args or {})}}
            if part.thought_signature:
                # Gemini wants it back on the next turn to keep its reasoning across the tool call.
                call["thought_signature"] = base64.b64encode(part.thought_signature).decode()
            calls.append(call)
        elif part.text:
            text.append(part.text)

    message: dict = {"role": "assistant", "content": "".join(text)}
    if thoughts:
        message["thinking"] = "\n\n".join(thoughts)
    if calls:
        message["tool_calls"] = calls
    u = resp.usage_metadata
    usage = {
        "prompt_eval_count": (u.prompt_token_count or 0) if u else 0,
        # written = answer + thinking, the same as Ollama's eval_count with think=True
        "eval_count": ((u.candidates_token_count or 0) + (u.thoughts_token_count or 0)) if u else 0,
        "total_duration": elapsed,
    }
    return message, usage
