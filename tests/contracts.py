import json
from pathlib import Path

import jsonschema

CONTRACTS = Path(__file__).parents[1] / "contracts"


def check_contract(name: str, body: dict) -> None:
    schema = json.loads((CONTRACTS / f"{name}.schema.json").read_text())
    jsonschema.validate(body, schema, format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER)
