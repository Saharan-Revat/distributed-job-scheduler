"""The Python model and the shared JSON Schema must agree on every sample."""

import json
from pathlib import Path

import jsonschema
import pytest
from djs_common.jobs import JobMessage
from pydantic import ValidationError

CONTRACTS = Path(__file__).parents[2] / "contracts"
SCHEMA = json.loads((CONTRACTS / "job-message.v1.schema.json").read_text())


def samples(kind):
    files = sorted((CONTRACTS / "samples" / kind).glob("*.json"))
    assert files
    return [pytest.param(f, id=f.stem) for f in files]


@pytest.mark.parametrize("file", samples("valid"))
def test_valid(file):
    jsonschema.validate(json.loads(file.read_text()), SCHEMA)
    JobMessage.model_validate_json(file.read_bytes())


@pytest.mark.parametrize("file", samples("invalid"))
def test_invalid(file):
    with pytest.raises(ValidationError):
        JobMessage.model_validate_json(file.read_bytes())


# JSON Schema treats "format" as a note unless a checker is installed for it, so
# the timezone sample is covered by the model only.
@pytest.mark.parametrize("file", [p for p in samples("invalid") if p.id != "no-timezone"])
def test_schema_rejects_invalid(file):
    validator = jsonschema.Draft202012Validator(
        SCHEMA, format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER
    )
    assert not validator.is_valid(json.loads(file.read_text()))
