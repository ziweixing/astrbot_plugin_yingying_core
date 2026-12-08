"""Validate pure redaction on synthetic rows; never open a live source in pytest."""

import importlib.util
from pathlib import Path

import pytest


def test_redacted_review_rows_have_no_human_or_model_labels():
    path = (
        Path(__file__).parents[3]
        / "06_脚本工具/yingying_implementation/extract_review_samples.py"
    )
    spec = importlib.util.spec_from_file_location("review_samples", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    common = {
        "session": "secret-session",
        "group_id": "123456789",
        "sender_id": "987654321",
        "sender_name": "SampleName",
        "is_bot": 0,
    }
    rows = [
        {
            **common,
            "text": "SampleName 请看 https://example.invalid/a 123456789 a@b.invalid",
        },
        {**common, "text": "password: fake-only"},
        {**common, "is_bot": 1, "text": "bot message"},
        {**common, "group_id": "", "text": "private message"},
        {**common, "group_id": "other", "is_bot": 1, "text": "OTHER_SCOPE_CANARY"},
    ]
    selected = module.select_samples(rows)
    assert len(selected) == 1
    sample = selected[0]
    assert "SampleName" not in sample["text"] and "123456789" not in sample["text"]
    assert "https://" not in sample["text"] and "@" not in sample["text"]
    assert not set(common) & set(sample)
    assert "OTHER_SCOPE_CANARY" not in sample["context_text"]
    assert "password" not in sample["context_text"]
    assert "机器人" in sample["context_text"]
    assert all(
        sample[k] == ""
        for k in (
            "should_reply",
            "action_or_chat",
            "owner",
            "worth_remembering",
            "model_suggestion",
        )
    )
    with pytest.raises(ValueError):
        module.select_samples(rows, limit=100)


def test_label_checker_reports_completion_without_claiming_authorship():
    path = (
        Path(__file__).parents[3]
        / "06_脚本工具/yingying_implementation/check_review_labels.py"
    )
    spec = importlib.util.spec_from_file_location("review_labels", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    base = {
        "sample_id": "REAL-001",
        "text": "synthetic only",
        "context_text": "fixture",
        "model_suggestion": "",
        "should_reply": "",
        "action_or_chat": "",
        "owner": "",
        "worth_remembering": "",
        "review_notes": "",
    }
    empty = module.check_rows([base], [base])
    assert (
        empty["format_valid"]
        and empty["complete_rows"] == 0
        and not empty["all_label_fields_complete"]
    )
    filled = {
        **base,
        "should_reply": "yes",
        "action_or_chat": "chat",
        "owner": "unclear",
        "worth_remembering": "no",
        "review_notes": "fixture uncertainty",
    }
    valid = module.check_rows([base], [filled])
    assert (
        valid["all_label_fields_complete"]
        and valid["authorship"] == "not_verified_by_this_script"
    )
    assert valid["semantic_acceptance"] == "not_evaluated"
    changed = module.check_rows(
        [base], [{**filled, "text": "edited input", "owner": "wrong-enum"}]
    )
    assert not changed["format_valid"]
    assert changed["error_counts"] == {
        "IMMUTABLE_SAMPLE_FIELD_CHANGED": 1,
        "INVALID_LABEL_OWNER": 1,
    }
