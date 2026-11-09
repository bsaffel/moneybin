"""Transport-neutral verified recipient identity for shared disclosure policy."""

from pydantic import BaseModel, ConfigDict, Field, field_validator


class VerifiedConnection(BaseModel):
    """Identity bound by verified authorization, never by tool arguments."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    issuer: str = Field(min_length=1, max_length=2048)
    subject: str = Field(min_length=1, max_length=1024)
    client_id: str = Field(min_length=1, max_length=2048)
    connection_id: str = Field(min_length=1, max_length=256)
    resource: str = Field(min_length=1, max_length=2048)

    @field_validator("*")
    @classmethod
    def _nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Verified identity fields must not be blank")
        return value
