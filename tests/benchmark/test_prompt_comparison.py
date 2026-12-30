import hashlib
import json
import sys
from pathlib import Path

import httpx
import pytest

from lotad.benchmark.__main__ import main
from lotad.benchmark.models import Decision, Matrix, digest, variants
from lotad.benchmark.prompting import feedback_prompt_text, prompt_text
from lotad.benchmark.providers import ANTHROPIC_URL, OPENAI_URL
from lotad.benchmark.runner import run

from .helpers import extraction, response


def test_old_condition_preserves_original_prompts():
    # Pin the published control, including whitespace, rather than the evolving new prompt.
    assert hashlib.sha256(prompt_text("simplified_old").encode()).hexdigest() == (
        "4994717e8b096587b8d2a9ed72acea1a78120e176c2073c69cbeb868f460df86"
    )
    for name in ("simplified_old", "legacy_corrected"):
        assert hashlib.sha256(feedback_prompt_text(name).encode()).hexdigest() == (
            "46d41bb7a176aa02a7abf32d38f5083076a01d198ef04110c1d71e23a65b1231"
        )
    assert prompt_text("simplified") != prompt_text("simplified_old")
    with pytest.raises(ValueError, match="Unknown extraction prompt"):
        feedback_prompt_text("feedback")


def test_winning_simplified_v2_preserves_both_stages():
    # The winning b979524 condition differs from the first experiment's simplified_old.
    assert hashlib.sha256(prompt_text("simplified_v2").encode()).hexdigest() == (
        "b2462cee17e820fdad6cb20566c182e75a11d53d79074c340b040ab83d28848a"
    )
    assert hashlib.sha256(feedback_prompt_text("simplified_v2").encode()).hexdigest() == (
        "afe06c12361b25febc1088a1ea808f0dd0974ee3ca6e8f84584a5b54d3ef8ace"
    )


def test_comparison_matrix_preserves_model_settings_and_cli_selects_both_prompts(
    monkeypatch, capsys
):
    path = Path("benchmarks/ingestion/matrix-simplified-comparison.json")
    original = Matrix.model_validate_json(Path("benchmarks/ingestion/matrix.json").read_text())
    comparison = Matrix.model_validate_json(path.read_text())
    assert comparison.model_dump(exclude={"version", "prompts"}) == original.model_dump(
        exclude={"version", "prompts"}
    )
    assert comparison.prompts == ["simplified_old", "simplified"]
    assert comparison.feedback == [False, True]
    monkeypatch.setattr(sys, "argv", ["benchmark", "plan", "--matrix", str(path)])
    main()
    plan = json.loads(capsys.readouterr().out)
    assert plan["variants"] == 24
    assert plan["extraction_calls"] == plan["feedback_calls_max"] == plan["cases"] * 12
    assert {v.split("/")[2] for v in plan["variant_ids"]} == {"simplified_old", "simplified"}


def test_luna_refinement_matrix_and_new_only_plan(monkeypatch, capsys):
    path = Path("benchmarks/ingestion/matrix-luna-refinement.json")
    original = Matrix.model_validate_json(Path("benchmarks/ingestion/matrix.json").read_text())
    comparison = Matrix.model_validate_json(path.read_text())
    assert comparison.models == [m for m in original.models if m.name == "luna"]
    assert comparison.model_dump(exclude={"version", "prompts", "models"}) == (
        original.model_dump(exclude={"version", "prompts", "models"})
    )
    assert comparison.prompts == ["simplified_v2", "simplified"]
    for extra, expected_prompts in [
        ([], set(comparison.prompts)),
        (["--prompt", "simplified"], {"simplified"}),
    ]:
        monkeypatch.setattr(sys, "argv", ["benchmark", "plan", "--matrix", str(path), *extra])
        main()
        plan = json.loads(capsys.readouterr().out)
        assert plan["variants"] == len(expected_prompts) * 2
        assert (
            plan["extraction_calls"]
            == plan["feedback_calls_max"]
            == (plan["cases"] * len(expected_prompts))
        )
        assert {v.split("/")[2] for v in plan["variant_ids"]} == expected_prompts
        assert all(v.startswith("luna/none/") for v in plan["variant_ids"])


@pytest.mark.parametrize("provider", ["anthropic", "openai"])
@pytest.mark.parametrize("baseline", ["simplified_old", "simplified_v2"])
async def test_each_condition_routes_and_hashes_actual_prompts_without_extra_calls(
    provider, baseline, dataset, matrix, tmp_path, monkeypatch, respx_mock
):
    matrix.prompts = [baseline, "simplified"]
    model = matrix.models[0]
    model.provider = provider
    if provider == "openai":
        model.efforts = ["none"]
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fake-key")
    monkeypatch.setenv("OPENAI_API_KEY", "fake-key")
    seen = []

    def respond(request):
        payload = json.loads(request.content)
        if provider == "anthropic":
            system = payload["system"][0]["text"]
            schema = payload["output_config"]["format"]["schema"]
        else:
            system = payload["input"][0]["content"]
            schema = payload["text"]["format"]["schema"]
        stage = "feedback" if "action" in schema["properties"] else "extraction"
        seen.append((stage, system))
        # Feedback is deliberately decision-only in both conditions.
        if stage == "feedback":
            assert set(schema["properties"]) == {"action", "matches", "reason"}
        value = (
            Decision(action="review", reason="Insufficient evidence")
            if stage == "feedback"
            else extraction()
        )
        raw = (
            response(value)
            if provider == "anthropic"
            else {
                "status": "completed",
                "usage": {"input_tokens": 100, "output_tokens": 40},
                "output": [
                    {
                        "type": "message",
                        "content": [{"type": "output_text", "text": value.model_dump_json()}],
                    }
                ],
            }
        )
        return httpx.Response(200, json=raw)

    url = ANTHROPIC_URL if provider == "anthropic" else OPENAI_URL
    route = respx_mock.post(url).mock(side_effect=respond)
    result = await run(dataset, matrix, variants(matrix), tmp_path, 1)
    assert result["completed_results"] == result["unique_calls"] == 4
    assert seen == [
        ("extraction", prompt_text(baseline)),
        (
            "feedback",
            prompt_text("feedback")
            + ("\n" + prompt_text("simplified_v2_feedback") if baseline == "simplified_v2" else ""),
        ),
        ("extraction", prompt_text("simplified")),
        ("feedback", prompt_text("feedback") + "\n" + prompt_text("simplified_feedback")),
    ]
    rows = json.loads((tmp_path / "results.json").read_text())
    assert rows[0]["call_keys"][0] == rows[1]["call_keys"][0]
    assert rows[2]["call_keys"][0] == rows[3]["call_keys"][0]
    assert rows[0]["call_keys"][0] != rows[2]["call_keys"][0]
    assert all(r["extraction"] == extraction().model_dump() for r in rows)
    assert not result["stopped"]
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    for name in matrix.prompts:
        assert manifest["prompts"][name] == digest(prompt_text(name))
        assert manifest["prompts"][f"feedback/{name}"] == digest(feedback_prompt_text(name))
    await run(dataset, matrix, variants(matrix), tmp_path, 1)
    assert route.call_count == 4

    original_feedback = feedback_prompt_text
    monkeypatch.setattr(
        "lotad.benchmark.runner.feedback_prompt_text",
        lambda name: original_feedback(name) + ("changed" if name == "simplified" else ""),
    )
    with pytest.raises(ValueError, match="manifest changed"):
        await run(dataset, matrix, variants(matrix), tmp_path, 1)
    assert route.call_count == 4
