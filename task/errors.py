class TaskNotFoundError(ValueError):
    pass


class InvalidResultError(ValueError):
    pass


class TaskRetryConflictError(ValueError):
    pass
