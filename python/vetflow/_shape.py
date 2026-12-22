"""What tasks return and read as JSON Schema, for the engine to compare before
a run. A schema here must never promise more than pydantic keeps to at run
time, or a flow that works would be refused.
"""

from __future__ import annotations

import json
from typing import Any, Literal

import pydantic
from pydantic.errors import PydanticInvalidForJsonSchema
from pydantic.json_schema import GenerateJsonSchema, JsonSchemaValue


def _lax(name: str) -> JsonSchemaValue:
    """Pydantic also takes numbers and times written as text, among others.
    The engine shows ``name`` in its messages."""
    return {"$comment": name, "type": ["number", "string", "boolean"]}


class _Shape(GenerateJsonSchema):
    """Leaves open whatever code of the user decides."""

    # What a union leaves out for having no schema, such as a function, never
    # comes from JSON either.
    ignored_warning_kinds = {"skipped-choice", "non-serializable-default"}

    def function_plain_schema(self, schema: Any) -> JsonSchemaValue:
        return {}

    def function_wrap_schema(self, schema: Any) -> JsonSchemaValue:
        return {}


def _of_pydantic(function: Any) -> bool:
    """Whether it is one of pydantic's own, as for a path, which do what the
    schema says."""
    return (getattr(function, "__module__", None) or "").startswith("pydantic")


class _Returned(_Shape):
    def function_after_schema(self, schema: Any) -> JsonSchemaValue:
        # A model validator gives back the model, and any other one can return
        # something else.
        gives_model = schema["schema"]["type"] in ("model", "dataclass")
        if gives_model or _of_pydantic(schema["function"]["function"]):
            return super().function_after_schema(schema)
        return {}

    def ser_schema(self, schema: Any) -> JsonSchemaValue | None:
        if schema["type"].startswith("function") and "return_schema" not in schema:
            if not _of_pydantic(schema["function"]):
                return {}
        return super().ser_schema(schema)


class _Read(_Shape):
    def function_before_schema(self, schema: Any) -> JsonSchemaValue:
        return {}

    def enum_schema(self, schema: Any) -> JsonSchemaValue:
        return self._only_text(super().enum_schema(schema))

    def literal_schema(self, schema: Any) -> JsonSchemaValue:
        return self._only_text(super().literal_schema(schema))

    def _only_text(self, schema: JsonSchemaValue) -> JsonSchemaValue:
        """Other values have several forms, as 1 can be read from True."""
        values = schema.get("enum", [schema.get("const")])
        return schema if all(isinstance(v, str) for v in values) else {}

    def int_schema(self, schema: Any) -> JsonSchemaValue:
        return _lax("an integer")

    def float_schema(self, schema: Any) -> JsonSchemaValue:
        return _lax("a number")

    def bool_schema(self, schema: Any) -> JsonSchemaValue:
        return _lax("a boolean")

    def date_schema(self, schema: Any) -> JsonSchemaValue:
        return _lax("a date")

    def datetime_schema(self, schema: Any) -> JsonSchemaValue:
        return _lax("a datetime")

    def time_schema(self, schema: Any) -> JsonSchemaValue:
        return _lax("a time")

    def timedelta_schema(self, schema: Any) -> JsonSchemaValue:
        return _lax("a duration")


def returned(adapter: pydantic.TypeAdapter[Any] | None) -> str | None:
    """The schema of what a task returns, as JSON text, or ``None`` when its
    type hint does not settle it."""
    return _schema(adapter, "serialization", _Returned)


def read(adapter: pydantic.TypeAdapter[Any] | None) -> str | None:
    """The schema of everything an input can be read from."""
    return _schema(adapter, "validation", _Read)


def _schema(
    adapter: pydantic.TypeAdapter[Any] | None,
    mode: Literal["serialization", "validation"],
    generator: type[_Shape],
) -> str | None:
    # A field with an alias has one name when it is stored and one or several
    # when it is read, and the schema shows only one of them.
    if adapter is None or _has_alias(adapter.core_schema):
        return None
    try:
        return json.dumps(adapter.json_schema(mode=mode, schema_generator=generator))
    except (PydanticInvalidForJsonSchema, pydantic.PydanticUserError):
        return None


def _has_alias(core_schema: Any) -> bool:
    if isinstance(core_schema, dict):
        if "validation_alias" in core_schema or "serialization_alias" in core_schema:
            return True
        return any(_has_alias(part) for part in core_schema.values())
    if isinstance(core_schema, (list, tuple)):
        return any(_has_alias(part) for part in core_schema)
    return False
