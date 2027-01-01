import hashlib
from importlib.resources import files

from lotad.agents.shared_prompts import prompt_text


def test_selected_prompt_revision_from_pr64():
    # Keep the selected bases frozen; shared production guidance is appended separately.
    prompts = files("lotad.agents").joinpath("prompts")
    simplified = prompts.joinpath("simplified.txt").read_text(encoding="utf-8")
    feedback = prompts.joinpath("feedback.txt").read_text(encoding="utf-8")
    assert hashlib.sha256(simplified.encode()).hexdigest() == (
        "4cfbc4b63ab9273e69c4d1530d79e39f9226d8eeba6ffdc5c978470c70eead25"
    )
    assert hashlib.sha256(feedback.encode()).hexdigest() == (
        "afe06c12361b25febc1088a1ea808f0dd0974ee3ca6e8f84584a5b54d3ef8ace"
    )


def test_production_selection_does_not_promote_latest_experimental_feedback():
    from lotad.benchmark.prompting import feedback_prompt_text
    from lotad.benchmark.prompting import prompt_text as benchmark_prompt

    guidance = (
        files("lotad.agents")
        .joinpath("prompts", "recording_boundaries.txt")
        .read_text(encoding="utf-8")
    )
    assert prompt_text("simplified") == benchmark_prompt("simplified") + "\n" + guidance
    assert prompt_text("feedback") == feedback_prompt_text("simplified_v2") + "\n" + guidance
    assert prompt_text("feedback") != feedback_prompt_text("simplified") + "\n" + guidance
