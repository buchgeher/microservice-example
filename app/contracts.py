"""
Contract loading and Inbound/Outbound JSON Schema validation
against specs/openapi.json, specs/asyncapi.json, and specs/schemas/customer.schema.json.
"""

import json
from pathlib import Path
from typing import Any, Dict

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from referencing import Registry, Resource

SPECS_DIR = Path(__file__).resolve().parent.parent / "specs"


def _load_json(path: Path) -> Dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


CUSTOMER_SCHEMA = _load_json(SPECS_DIR / "schemas" / "customer.schema.json")
OPENAPI_SPEC = _load_json(SPECS_DIR / "openapi.json")
ASYNCAPI_SPEC = _load_json(SPECS_DIR / "asyncapi.json")

# Build a referencing Registry so relative $ref ("./schemas/customer.schema.json") resolves cleanly
_REGISTRY = Registry().with_resources(
    [
        (
            "./schemas/customer.schema.json",
            Resource.from_contents(CUSTOMER_SCHEMA),
        ),
        (
            "https://api.example.com/schemas/customer.schema.json",
            Resource.from_contents(CUSTOMER_SCHEMA),
        ),
    ]
)

_FORMAT_CHECKER = FormatChecker()

_REST_CREATE_VALIDATOR = Draft202012Validator(
    OPENAPI_SPEC["components"]["schemas"]["CustomerCreate"],
    registry=_REGISTRY,
    format_checker=_FORMAT_CHECKER,
)
_CUSTOMER_VALIDATOR = Draft202012Validator(
    CUSTOMER_SCHEMA,
    registry=_REGISTRY,
    format_checker=_FORMAT_CHECKER,
)
_ASYNC_EVENT_VALIDATOR = Draft202012Validator(
    ASYNCAPI_SPEC["components"]["messages"]["CustomerEvent"]["payload"],
    registry=_REGISTRY,
    format_checker=_FORMAT_CHECKER,
)
_ASYNC_IMPORT_CMD_VALIDATOR = Draft202012Validator(
    ASYNCAPI_SPEC["components"]["messages"]["ImportCustomerCommand"]["payload"],
    registry=_REGISTRY,
    format_checker=_FORMAT_CHECKER,
)
_ASYNC_SYNC_CMD_VALIDATOR = Draft202012Validator(
    ASYNCAPI_SPEC["components"]["messages"]["SyncCustomersCommand"]["payload"],
    registry=_REGISTRY,
    format_checker=_FORMAT_CHECKER,
)
_ASYNC_DATA_VALIDATOR = Draft202012Validator(
    ASYNCAPI_SPEC["components"]["messages"]["CustomerDataEvent"]["payload"],
    registry=_REGISTRY,
    format_checker=_FORMAT_CHECKER,
)


class ContractValidationError(ValueError):
    """Raised when an inbound or outbound payload violates the API contract."""


def _validate(validator: Draft202012Validator, payload: Any, context: str) -> None:
    try:
        validator.validate(payload)
    except ValidationError as exc:
        raise ContractValidationError(f"[{context}] {exc.message}") from exc


def validate_rest_create_input(payload: Dict[str, Any]) -> None:
    _validate(_REST_CREATE_VALIDATOR, payload, "REST Inbound CustomerCreate")


def validate_customer_output(payload: Dict[str, Any]) -> None:
    _validate(_CUSTOMER_VALIDATOR, payload, "REST Outbound Customer")


def validate_async_event(payload: Dict[str, Any]) -> None:
    _validate(_ASYNC_EVENT_VALIDATOR, payload, "Kafka Outbound CustomerEvent")


def validate_async_data_event(payload: Dict[str, Any]) -> None:
    _validate(_ASYNC_DATA_VALIDATOR, payload, "Kafka Outbound CustomerDataEvent")


def validate_async_command(payload: Dict[str, Any]) -> str:
    """Validates an inbound Kafka command and returns its commandType."""
    cmd_type = payload.get("commandType") if isinstance(payload, dict) else None
    if cmd_type == "ImportCustomer":
        _validate(_ASYNC_IMPORT_CMD_VALIDATOR, payload, "Kafka Inbound ImportCustomerCommand")
        return "ImportCustomer"
    if cmd_type == "SyncCustomers":
        _validate(_ASYNC_SYNC_CMD_VALIDATOR, payload, "Kafka Inbound SyncCustomersCommand")
        return "SyncCustomers"
    raise ContractValidationError(
        f"[Kafka Inbound Command] Unknown or missing commandType: {cmd_type!r}"
    )
