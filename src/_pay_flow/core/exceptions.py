class BaseAppException(Exception):
    def __init__(self, message: str, detail: str = ""):
        self.message = message
        self.detail = detail
        super().__init__(self.message)


class PaymentNotFoundError(BaseAppException):
    pass


class ExternalServiceError(BaseAppException):
    pass


class DatabaseError(BaseAppException):
    pass
