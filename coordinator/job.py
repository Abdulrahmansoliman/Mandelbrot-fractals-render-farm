from pydantic import BaseModel, ConfigDict, Field, model_validator


class JobAlreadyExistsError(ValueError):
    pass


class JobNotFoundError(ValueError):
    pass


class ImageNotReadyError(ValueError):
    pass


class RenderJob(BaseModel):
    model_config = ConfigDict(extra="forbid")

    width: int = Field(ge=2)
    height: int = Field(ge=2)
    tile_size: int = Field(default=100, ge=1)
    max_iterations: int = Field(default=100, ge=1)
    real_min: float = Field(default=-2.0, allow_inf_nan=False)
    real_max: float = Field(default=1.0, allow_inf_nan=False)
    imag_min: float = Field(default=-1.125, allow_inf_nan=False)
    imag_max: float = Field(default=1.125, allow_inf_nan=False)

    @model_validator(mode="after")
    def check_bounds(self):
        if self.real_min >= self.real_max or self.imag_min >= self.imag_max:
            raise ValueError("Each minimum bound must be smaller than its maximum")
        return self
