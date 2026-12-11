from pydantic import BaseModel, Field


class FailedTaskRetry(BaseModel):
    job_id: str = Field(min_length=1)
    attempt: int = Field(ge=1, strict=True)


class CompletionResend(BaseModel):
    job_id: str = Field(min_length=1)
    attempt: int = Field(ge=1, strict=True)
